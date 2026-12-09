// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

//! Non-blocking streaming JSON-RPC response scanner built on `simd-json-scanner`
//! (zero-copy SIMD `memchr2` with an `actson`-compatible event API).

use crate::model::{IdContext, ProxyError, RequestId};
use simd_json_scanner::{JsonEvent, JsonParser};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanState {
    AwaitTopLevel,
    InObject,
    InObjectHasPrevKey,
    InObjectSkipping,
    InErrorObject,
    InErrorObjectHasPrevKey,
    InErrorObjectSkipping,
}

/// Stack-allocated 1-byte key tag — zero `String` allocation for top-level JSON-RPC keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrevKey {
    None,
    Id,
    Result,
    Error,
    ErrorCode,
    ErrorMessage,
    Other,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Acc {
    pub id: Option<IdContext>,
    pub result_non_null: Option<bool>,
    pub error_non_null: bool,
    pub error_code: Option<i32>,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ContinueState {
    pub scan_state: ScanState,
    pub acc: Acc,
    pub depth_to_skip: usize,
    pub previous_key: PrevKey,
    pub previous_key_start_offset: usize,
    /// Chunk-relative byte offset where the current root object started.
    pub object_start_at: usize,
    /// Parser-lifetime byte offset where the current root object started.
    pub object_start_parser_offset: usize,
}

impl ContinueState {
    pub fn initial() -> Self {
        Self {
            scan_state: ScanState::AwaitTopLevel,
            acc: Acc::default(),
            depth_to_skip: 0,
            previous_key: PrevKey::None,
            previous_key_start_offset: 0,
            object_start_at: 0,
            object_start_parser_offset: 0,
        }
    }

    pub fn with_reset_chunk_offset(mut self) -> Self {
        self.object_start_at = 0;
        self
    }
}

#[derive(Debug)]
pub enum CutResult {
    Done {
        object_start_at: usize,
        object_end_at: usize,
        acc: Acc,
    },
    Continue(ContinueState),
    TopLevelArray {
        at: usize,
    },
    Error(ProxyError),
}

/// Wraps `simd_json_scanner::JsonParser` (zero-copy SIMD string scanning, `actson`-like API).
pub struct ScanSession {
    parser: JsonParser,
    base_parser_offset: usize,
}

impl ScanSession {
    pub fn new() -> Self {
        Self {
            parser: JsonParser::new(),
            base_parser_offset: 0,
        }
    }

    pub fn parsed_bytes(&self) -> usize {
        self.parser.parsed_bytes()
    }

    pub fn reset_chunk_base(&mut self) {
        self.base_parser_offset = self.parser.parsed_bytes();
    }

    pub fn finish_input(&mut self) {
        self.parser.finish();
    }

    /// Drains all events available in `chunk` starting from `*cursor` until `NeedMoreInput`,
    /// an object end `}`, a top-level array bracket `[` / `]`, or an error.
    pub fn compute_cut(
        &mut self,
        mut st: ContinueState,
        chunk: &[u8],
        cursor: &mut usize,
    ) -> CutResult {
        loop {
            let before = self.parser.parsed_bytes();
            let event = match self.parser.next_event(chunk, cursor) {
                Ok(None) | Ok(Some(JsonEvent::NeedMoreInput)) => return CutResult::Continue(st),
                Ok(Some(ev)) => ev,
                Err(e) => return CutResult::Error(ProxyError::JsonScan(e.to_string())),
            };
            let after = self.parser.parsed_bytes();

            match (st.scan_state, event) {
                (ScanState::AwaitTopLevel, JsonEvent::StartObject) => {
                    let obj_start_parser = after.saturating_sub(1);
                    let obj_start_chunk = obj_start_parser.saturating_sub(self.base_parser_offset);
                    st.scan_state = ScanState::InObject;
                    st.depth_to_skip = 0;
                    st.previous_key = PrevKey::None;
                    st.previous_key_start_offset = 0;
                    st.object_start_at = obj_start_chunk;
                    st.object_start_parser_offset = obj_start_parser;
                }

                (ScanState::AwaitTopLevel, JsonEvent::StartArray | JsonEvent::EndArray) => {
                    let at = after.saturating_sub(self.base_parser_offset);
                    return CutResult::TopLevelArray { at };
                }

                (ScanState::AwaitTopLevel, _) => {}

                (ScanState::InObject, JsonEvent::EndObject) => {
                    let obj_end_chunk = after.saturating_sub(self.base_parser_offset);
                    return CutResult::Done {
                        object_start_at: st.object_start_at,
                        object_end_at: obj_end_chunk,
                        acc: st.acc,
                    };
                }

                (ScanState::InObject, JsonEvent::FieldName) => {
                    let name = self.parser.current_str().unwrap_or_default();
                    let key_len = name.len();
                    let tag = match name {
                        "id" => {
                            // Capture string IDs (e.g. `"id":"req-1"`); all other strings stay zero-copy!
                            self.parser.set_capture_next_string(true);
                            PrevKey::Id
                        }
                        "result" => PrevKey::Result,
                        "error" => PrevKey::Error,
                        _ => PrevKey::Other,
                    };
                    let key_start = find_key_start_offset(
                        chunk,
                        self.base_parser_offset,
                        before,
                        after,
                        key_len,
                    );
                    st.scan_state = ScanState::InObjectHasPrevKey;
                    st.previous_key = tag;
                    st.previous_key_start_offset = key_start;
                }

                (ScanState::InObject, JsonEvent::StartObject | JsonEvent::StartArray) => {
                    st.scan_state = ScanState::InObjectSkipping;
                    st.depth_to_skip = 1;
                    st.previous_key = PrevKey::None;
                }

                (ScanState::InObjectHasPrevKey, JsonEvent::StartObject) => {
                    let key = st.previous_key;
                    let from = st
                        .previous_key_start_offset
                        .saturating_sub(st.object_start_parser_offset);
                    let to = after.saturating_sub(st.object_start_parser_offset);
                    st.acc = handle_response_member(st.acc, key, event, &self.parser, from, to);
                    if key == PrevKey::Error {
                        st.scan_state = ScanState::InErrorObject;
                        st.depth_to_skip = 0;
                    } else {
                        st.scan_state = ScanState::InObjectSkipping;
                        st.depth_to_skip = 1;
                    }
                    st.previous_key = PrevKey::None;
                    st.previous_key_start_offset = 0;
                }

                (ScanState::InObjectHasPrevKey, JsonEvent::StartArray) => {
                    let key = st.previous_key;
                    let from = st
                        .previous_key_start_offset
                        .saturating_sub(st.object_start_parser_offset);
                    let to = after.saturating_sub(st.object_start_parser_offset);
                    st.acc = handle_response_member(st.acc, key, event, &self.parser, from, to);
                    st.scan_state = ScanState::InObjectSkipping;
                    st.depth_to_skip = 1;
                    st.previous_key = PrevKey::None;
                    st.previous_key_start_offset = 0;
                }

                (ScanState::InObjectHasPrevKey, value_ev) => {
                    let key = st.previous_key;
                    let from = st
                        .previous_key_start_offset
                        .saturating_sub(st.object_start_parser_offset);
                    let to = after.saturating_sub(st.object_start_parser_offset);
                    st.acc = handle_response_member(st.acc, key, value_ev, &self.parser, from, to);
                    st.scan_state = ScanState::InObject;
                    st.previous_key = PrevKey::None;
                    st.previous_key_start_offset = 0;
                }

                (ScanState::InObjectSkipping, JsonEvent::StartObject | JsonEvent::StartArray) => {
                    st.depth_to_skip += 1;
                }

                (ScanState::InObjectSkipping, JsonEvent::EndObject | JsonEvent::EndArray) => {
                    st.depth_to_skip = st.depth_to_skip.saturating_sub(1);
                    if st.depth_to_skip == 0 {
                        st.scan_state = ScanState::InObject;
                    }
                }

                (ScanState::InObjectSkipping, _) => {}

                // Inside top-level `"error": { ... }`
                (ScanState::InErrorObject, JsonEvent::EndObject) => {
                    st.scan_state = ScanState::InObject;
                    st.previous_key = PrevKey::None;
                }

                (ScanState::InErrorObject, JsonEvent::FieldName) => {
                    let tag = match self.parser.current_str().unwrap_or_default() {
                        "code" => PrevKey::ErrorCode,
                        "message" => {
                            self.parser.set_capture_next_string(true);
                            PrevKey::ErrorMessage
                        }
                        _ => PrevKey::Other,
                    };
                    st.scan_state = ScanState::InErrorObjectHasPrevKey;
                    st.previous_key = tag;
                }

                (
                    ScanState::InErrorObjectHasPrevKey,
                    JsonEvent::StartObject | JsonEvent::StartArray,
                ) => {
                    st.scan_state = ScanState::InErrorObjectSkipping;
                    st.depth_to_skip = 1;
                    st.previous_key = PrevKey::None;
                }

                (ScanState::InErrorObjectHasPrevKey, value_ev) => {
                    match (st.previous_key, value_ev) {
                        (PrevKey::ErrorCode, JsonEvent::ValueInt) => {
                            st.acc.error_code = self.parser.current_int().map(|v| v as i32);
                        }
                        (PrevKey::ErrorMessage, JsonEvent::ValueString) => {
                            st.acc.error_message =
                                self.parser.current_str().map(ToOwned::to_owned);
                        }
                        _ => {}
                    }
                    st.scan_state = ScanState::InErrorObject;
                    st.previous_key = PrevKey::None;
                }

                (
                    ScanState::InErrorObjectSkipping,
                    JsonEvent::StartObject | JsonEvent::StartArray,
                ) => {
                    st.depth_to_skip += 1;
                }

                (
                    ScanState::InErrorObjectSkipping,
                    JsonEvent::EndObject | JsonEvent::EndArray,
                ) => {
                    st.depth_to_skip = st.depth_to_skip.saturating_sub(1);
                    if st.depth_to_skip == 0 {
                        st.scan_state = ScanState::InErrorObject;
                    }
                }

                (ScanState::InErrorObjectSkipping, _) => {}

                (state, ev) => {
                    return CutResult::Error(ProxyError::JsonScan(format!(
                        "malformed JSON: unexpected {ev:?} in scan state {state:?}"
                    )));
                }
            }
        }
    }
}

impl Default for ScanSession {
    fn default() -> Self {
        Self::new()
    }
}

fn find_key_start_offset(
    chunk: &[u8],
    base_parser_offset: usize,
    before: usize,
    after: usize,
    key_len: usize,
) -> usize {
    let approx = after.saturating_sub(key_len + 2);
    if approx < base_parser_offset {
        return approx;
    }
    let rel = approx - base_parser_offset;
    if chunk.get(rel) == Some(&b'"') {
        return approx;
    }
    let start_rel = before.saturating_sub(base_parser_offset).min(chunk.len());
    let end_rel = after.saturating_sub(base_parser_offset).min(chunk.len());
    if let Some(pos) = chunk[start_rel..end_rel].iter().position(|&b| b == b'"') {
        base_parser_offset + start_rel + pos
    } else {
        approx
    }
}

/// Pure member handler matching Scala's `streams.responseMember`.
fn handle_response_member(
    mut acc: Acc,
    key: PrevKey,
    ev: JsonEvent,
    parser: &JsonParser,
    from: usize,
    to: usize,
) -> Acc {
    match key {
        PrevKey::Id => match ev {
            JsonEvent::ValueInt => {
                if let Some(v) = parser.current_int() {
                    acc.id = Some(IdContext {
                        value: RequestId::Num(v),
                        from,
                        to,
                    });
                }
            }
            JsonEvent::ValueString => {
                if let Some(s) = parser.current_str() {
                    acc.id = Some(IdContext {
                        value: RequestId::Txt(s.to_owned()),
                        from,
                        to,
                    });
                }
            }
            _ => {}
        },
        PrevKey::Result => {
            if acc.result_non_null.is_none() {
                acc.result_non_null = Some(ev != JsonEvent::ValueNull);
            }
        }
        PrevKey::Error => {
            if ev != JsonEvent::ValueNull {
                acc.error_non_null = true;
            }
        }
        _ => {}
    }
    acc
}
