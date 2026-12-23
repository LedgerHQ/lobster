// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

//! Non-blocking, zero-copy SIMD streaming JSON event scanner with an `actson`-like interface.
//!
//! - Uses `memchr::memchr2` (NEON on AArch64, AVX2/SSE2 on x86_64) to scan string tokens at
//!   memory bandwidth without copying or allocating when `capture_strings` is `false`.
//! - Fully incremental (`JsonEvent::NeedMoreInput`) across arbitrary chunk boundaries (down to 1 byte).
//! - Exposes exact `parsed_bytes()` offsets for zero-parse byte slicing (e.g. JSON-RPC `id` splicing).

use memchr::memchr2;
use smallvec::SmallVec;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonEvent {
    NeedMoreInput,
    StartObject,
    EndObject,
    StartArray,
    EndArray,
    FieldName,
    ValueString,
    ValueInt,
    ValueFloat,
    ValueTrue,
    ValueFalse,
    ValueNull,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ParserError {
    #[error("unexpected byte 0x{0:02x}")]
    UnexpectedByte(u8),
    #[error("unexpected end of input")]
    UnexpectedEof,
    #[error("invalid literal")]
    InvalidLiteral,
    #[error("unmatched closing delimiter")]
    UnmatchedDelimiter,
}

/// 1-byte container state (fits 16 levels in 16 bytes — a single quarter cache line).
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Container {
    ObjExpectKey,
    ObjExpectColon,
    ObjExpectValue,
    ObjExpectComma,
    ArrExpectValue,
    ArrExpectComma,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Ready,
    InString {
        is_field: bool,
        escaped: bool,
        capture: bool,
    },
    InNumber {
        is_float: bool,
    },
    InLiteral {
        target: &'static [u8],
        matched: usize,
        event: JsonEvent,
    },
}

const MAX_CAPTURE_BYTES: usize = 4096;

/// Non-blocking streaming JSON event parser with an `actson`-compatible API.
///
/// Call [`feed`] with each incoming chunk, then loop on [`next_event`] until
/// `Ok(Some(JsonEvent::NeedMoreInput))`. Call [`finish`] at EOF.
///
/// By default, `FieldName` tokens are captured (for `current_str()`), while `ValueString` tokens
/// are **scanned with SIMD (`memchr2`) without copying** unless [`set_capture_next_string(true)`]
/// is called (e.g. right after seeing `"id"` or `"message"`).
pub struct JsonParser {
    mode: Mode,
    /// Inline up to 16 nested containers on the stack (0 heap allocation for typical JSON-RPC).
    stack: SmallVec<[Container; 16]>,
    parsed: usize,
    done: bool,
    capture_next_string: bool,
    /// Inline up to 64 bytes on the stack for short captured tokens (`FieldName`, `id`, `error.message`).
    scratch: SmallVec<[u8; 64]>,
    /// Tracks whether `scratch` currently holds valid UTF-8 for `current_str()`.
    scratch_valid: bool,
    /// Numeric token inline buffer (no heap allocation for numbers).
    num_buf: [u8; 64],
    num_len: usize,
}

impl JsonParser {
    pub fn new() -> Self {
        Self {
            mode: Mode::Ready,
            stack: SmallVec::new(),
            parsed: 0,
            done: false,
            capture_next_string: false,
            scratch: SmallVec::new(),
            scratch_valid: false,
            num_buf: [0; 64],
            num_len: 0,
        }
    }

    /// Resets the parser for reuse without freeing its tiny internal buffers.
    pub fn reset(&mut self) {
        self.mode = Mode::Ready;
        self.stack.clear();
        self.parsed = 0;
        self.done = false;
        self.capture_next_string = false;
        self.scratch.clear();
        self.scratch_valid = false;
        self.num_len = 0;
    }

    /// Instructs the parser whether to capture the next `ValueString` into `current_str()`.
    /// When `false` (the default), string values are SIMD-scanned with zero copies.
    #[inline]
    pub fn set_capture_next_string(&mut self, capture: bool) {
        self.capture_next_string = capture;
    }

    /// Total number of bytes consumed by the parser across all chunks so far.
    #[inline]
    pub fn parsed_bytes(&self) -> usize {
        self.parsed
    }

    /// Signals EOF on the input stream.
    #[inline]
    pub fn finish(&mut self) {
        self.done = true;
    }

    /// Returns the captured string for the last `FieldName` or captured `ValueString`.
    #[inline]
    pub fn current_str(&self) -> Option<&str> {
        if self.scratch_valid {
            std::str::from_utf8(&self.scratch).ok()
        } else {
            None
        }
    }

    /// Parses the last `ValueInt` token as `i64` directly from the inline stack buffer.
    #[inline]
    pub fn current_int(&self) -> Option<i64> {
        std::str::from_utf8(&self.num_buf[..self.num_len])
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
    }

    /// Advances the parser on `input` starting at `*cursor`, returning the next `JsonEvent`.
    /// Updates `*cursor` and `self.parsed` by the exact number of bytes consumed.
    pub fn next_event(
        &mut self,
        input: &[u8],
        cursor: &mut usize,
    ) -> Result<Option<JsonEvent>, ParserError> {
        loop {
            match self.mode {
                Mode::InString {
                    is_field,
                    mut escaped,
                    capture,
                } => {
                    let slice = &input[*cursor..];
                    if slice.is_empty() {
                        return if self.done {
                            Err(ParserError::UnexpectedEof)
                        } else {
                            Ok(Some(JsonEvent::NeedMoreInput))
                        };
                    }

                    let mut i = 0usize;
                    while i < slice.len() {
                        if escaped {
                            if capture && self.scratch.len() < MAX_CAPTURE_BYTES {
                                let unescaped = match slice[i] {
                                    b'"' => b'"',
                                    b'\\' => b'\\',
                                    b'/' => b'/',
                                    b'n' => b'\n',
                                    b'r' => b'\r',
                                    b't' => b'\t',
                                    b'b' => 0x08,
                                    b'f' => 0x0C,
                                    other => other,
                                };
                                self.scratch.push(unescaped);
                            }
                            escaped = false;
                            i += 1;
                            continue;
                        }

                        // SIMD fast scan (NEON / AVX2) for closing `"` or escape `\`.
                        match memchr2(b'"', b'\\', &slice[i..]) {
                            Some(rel) => {
                                if capture && rel > 0 && self.scratch.len() < MAX_CAPTURE_BYTES {
                                    let room = MAX_CAPTURE_BYTES - self.scratch.len();
                                    let take = rel.min(room);
                                    self.scratch.extend_from_slice(&slice[i..i + take]);
                                }
                                let hit = slice[i + rel];
                                i += rel + 1;
                                if hit == b'"' {
                                    *cursor += i;
                                    self.parsed += i;
                                    self.mode = Mode::Ready;
                                    self.scratch_valid = capture;
                                    if is_field {
                                        self.on_field_name();
                                        return Ok(Some(JsonEvent::FieldName));
                                    } else {
                                        self.on_value_complete();
                                        return Ok(Some(JsonEvent::ValueString));
                                    }
                                } else {
                                    // hit == b'\\'
                                    escaped = true;
                                }
                            }
                            None => {
                                // Entire remaining slice is plain string bytes — zero copy when !capture!
                                if capture && self.scratch.len() < MAX_CAPTURE_BYTES {
                                    let room = MAX_CAPTURE_BYTES - self.scratch.len();
                                    let take = (slice.len() - i).min(room);
                                    self.scratch.extend_from_slice(&slice[i..i + take]);
                                }
                                let consumed = slice.len();
                                *cursor += consumed;
                                self.parsed += consumed;
                                self.mode = Mode::InString {
                                    is_field,
                                    escaped,
                                    capture,
                                };
                                return if self.done {
                                    Err(ParserError::UnexpectedEof)
                                } else {
                                    Ok(Some(JsonEvent::NeedMoreInput))
                                };
                            }
                        }
                    }

                    *cursor += i;
                    self.parsed += i;
                    self.mode = Mode::InString {
                        is_field,
                        escaped,
                        capture,
                    };
                    return if self.done {
                        Err(ParserError::UnexpectedEof)
                    } else {
                        Ok(Some(JsonEvent::NeedMoreInput))
                    };
                }

                Mode::InNumber { mut is_float } => {
                    let slice = &input[*cursor..];
                    let mut i = 0usize;
                    while i < slice.len() {
                        let b = slice[i];
                        match b {
                            b'0'..=b'9' => {
                                if self.num_len < self.num_buf.len() {
                                    self.num_buf[self.num_len] = b;
                                    self.num_len += 1;
                                }
                                i += 1;
                            }
                            b'.' | b'e' | b'E' | b'+' | b'-' => {
                                is_float = true;
                                if self.num_len < self.num_buf.len() {
                                    self.num_buf[self.num_len] = b;
                                    self.num_len += 1;
                                }
                                i += 1;
                            }
                            _ => {
                                // Delimiter reached — do NOT consume delimiter byte so `parsed_bytes()` is exact!
                                *cursor += i;
                                self.parsed += i;
                                self.mode = Mode::Ready;
                                self.on_value_complete();
                                return Ok(Some(if is_float {
                                    JsonEvent::ValueFloat
                                } else {
                                    JsonEvent::ValueInt
                                }));
                            }
                        }
                    }
                    *cursor += i;
                    self.parsed += i;
                    self.mode = Mode::InNumber { is_float };
                    if self.done {
                        self.mode = Mode::Ready;
                        self.on_value_complete();
                        return Ok(Some(if is_float {
                            JsonEvent::ValueFloat
                        } else {
                            JsonEvent::ValueInt
                        }));
                    }
                    return Ok(Some(JsonEvent::NeedMoreInput));
                }

                Mode::InLiteral {
                    target,
                    mut matched,
                    event,
                } => {
                    let slice = &input[*cursor..];
                    let mut i = 0usize;
                    while i < slice.len() && matched < target.len() {
                        if slice[i] != target[matched] {
                            return Err(ParserError::InvalidLiteral);
                        }
                        matched += 1;
                        i += 1;
                    }
                    *cursor += i;
                    self.parsed += i;
                    if matched == target.len() {
                        self.mode = Mode::Ready;
                        self.on_value_complete();
                        return Ok(Some(event));
                    }
                    self.mode = Mode::InLiteral {
                        target,
                        matched,
                        event,
                    };
                    return if self.done {
                        Err(ParserError::UnexpectedEof)
                    } else {
                        Ok(Some(JsonEvent::NeedMoreInput))
                    };
                }

                Mode::Ready => {
                    // Skip ASCII whitespace
                    let slice = &input[*cursor..];
                    let ws = slice
                        .iter()
                        .position(|b| !matches!(b, b' ' | b'\t' | b'\n' | b'\r'))
                        .unwrap_or(slice.len());
                    if ws > 0 {
                        *cursor += ws;
                        self.parsed += ws;
                    }
                    if *cursor >= input.len() {
                        return if self.done {
                            if self.stack.is_empty() {
                                Ok(None)
                            } else {
                                Err(ParserError::UnexpectedEof)
                            }
                        } else {
                            Ok(Some(JsonEvent::NeedMoreInput))
                        };
                    }

                    let b = input[*cursor];
                    *cursor += 1;
                    self.parsed += 1;

                    match b {
                        b'{' => {
                            self.on_value_start();
                            self.stack.push(Container::ObjExpectKey);
                            return Ok(Some(JsonEvent::StartObject));
                        }
                        b'}' => match self.stack.pop() {
                            Some(
                                Container::ObjExpectKey
                                | Container::ObjExpectColon
                                | Container::ObjExpectValue
                                | Container::ObjExpectComma,
                            ) => {
                                self.on_value_complete();
                                return Ok(Some(JsonEvent::EndObject));
                            }
                            _ => return Err(ParserError::UnmatchedDelimiter),
                        },
                        b'[' => {
                            self.on_value_start();
                            self.stack.push(Container::ArrExpectValue);
                            return Ok(Some(JsonEvent::StartArray));
                        }
                        b']' => match self.stack.pop() {
                            Some(Container::ArrExpectValue | Container::ArrExpectComma) => {
                                self.on_value_complete();
                                return Ok(Some(JsonEvent::EndArray));
                            }
                            _ => return Err(ParserError::UnmatchedDelimiter),
                        },
                        b':' => match self.stack.last_mut() {
                            Some(c @ Container::ObjExpectColon) => *c = Container::ObjExpectValue,
                            _ => return Err(ParserError::UnexpectedByte(b)),
                        },
                        b',' => match self.stack.last_mut() {
                            Some(c @ Container::ObjExpectComma) => *c = Container::ObjExpectKey,
                            Some(c @ Container::ArrExpectComma) => *c = Container::ArrExpectValue,
                            _ => return Err(ParserError::UnexpectedByte(b)),
                        },
                        b'"' => {
                            let is_field =
                                matches!(self.stack.last(), Some(Container::ObjExpectKey));
                            let capture = if is_field {
                                // Only capture field names at depth <= 2 (root object & error object)
                                self.stack.len() <= 2
                            } else {
                                let c = self.capture_next_string;
                                self.capture_next_string = false;
                                c
                            };
                            if capture {
                                self.scratch.clear();
                            }
                            self.scratch_valid = false;
                            self.mode = Mode::InString {
                                is_field,
                                escaped: false,
                                capture,
                            };
                        }
                        b'-' | b'0'..=b'9' => {
                            self.capture_next_string = false;
                            self.num_buf[0] = b;
                            self.num_len = 1;
                            self.mode = Mode::InNumber { is_float: false };
                        }
                        b't' => {
                            self.capture_next_string = false;
                            self.mode = Mode::InLiteral {
                                target: b"true",
                                matched: 1,
                                event: JsonEvent::ValueTrue,
                            };
                        }
                        b'f' => {
                            self.capture_next_string = false;
                            self.mode = Mode::InLiteral {
                                target: b"false",
                                matched: 1,
                                event: JsonEvent::ValueFalse,
                            };
                        }
                        b'n' => {
                            self.capture_next_string = false;
                            self.mode = Mode::InLiteral {
                                target: b"null",
                                matched: 1,
                                event: JsonEvent::ValueNull,
                            };
                        }
                        other => return Err(ParserError::UnexpectedByte(other)),
                    }
                }
            }
        }
    }

    #[inline]
    fn on_field_name(&mut self) {
        if let Some(c @ Container::ObjExpectKey) = self.stack.last_mut() {
            *c = Container::ObjExpectColon;
        }
    }

    #[inline]
    fn on_value_start(&mut self) {
        self.capture_next_string = false;
    }

    #[inline]
    fn on_value_complete(&mut self) {
        match self.stack.last_mut() {
            Some(c @ Container::ObjExpectValue) => *c = Container::ObjExpectComma,
            Some(c @ Container::ArrExpectValue) => *c = Container::ArrExpectComma,
            _ => {}
        }
    }
}

impl Default for JsonParser {
    fn default() -> Self {
        Self::new()
    }
}
