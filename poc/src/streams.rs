// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

//! Functional streaming combinators (`decode`, `encode`, `recover_between_objects`)
//! directly mirroring `lobster.streams` in Scala, using `futures::Stream` and zero-copy `Bytes`.

use crate::model::{
    ErrorContext, ErrorSource, JrpcError, ProxyError, RequestId, ResponseFrame, Shape,
};
use crate::scanner::{Acc, ContinueState, CutResult, PrevKey, ScanSession, ScanState};
use bytes::{BufMut, Bytes, BytesMut};
use futures_core::Stream;
use futures_util::StreamExt;
use std::collections::{HashSet, VecDeque};
use std::pin::Pin;

pub type FrameStream = Pin<Box<dyn Stream<Item = Result<ResponseFrame, ProxyError>> + Send>>;
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, ProxyError>> + Send>>;

enum StreamPhase {
    Header { pending: BytesMut },
    Body,
    ErrorBody { error: ErrorContext },
}

fn is_header_passed(acc: &Acc) -> bool {
    acc.result_non_null == Some(true)
}

fn is_error_header_passed(acc: &Acc) -> bool {
    acc.error_non_null && acc.error_code.is_some()
}

/// Detects when a `"result": "..."` string value has started (opening `"` seen),
/// so `Header` is emitted immediately and large string results stream without buffering.
fn is_string_result_started(cont: &ContinueState, obj: &[u8]) -> bool {
    if cont.acc.result_non_null.is_some() {
        return false;
    }
    if cont.previous_key != PrevKey::Result {
        return false;
    }
    let key_at = match cont
        .previous_key_start_offset
        .checked_sub(cont.object_start_parser_offset)
    {
        Some(idx) if idx < obj.len() => idx,
        _ => return false,
    };
    let mut after_colon = false;
    for &b in &obj[key_at..] {
        if !after_colon {
            if b == b':' {
                after_colon = true;
            }
        } else if !matches!(b, b' ' | b'\n' | b'\r' | b'\t') {
            return b == b'"';
        }
    }
    false
}

/// Pure incremental decoder state, usable both synchronously (in tests/pipes) and inside async `Stream`.
pub struct Decoder {
    session: ScanSession,
    phase: StreamPhase,
    state: ContinueState,
}

impl Decoder {
    pub fn new() -> Self {
        Self {
            session: ScanSession::new(),
            phase: StreamPhase::Header {
                pending: BytesMut::new(),
            },
            state: ContinueState::initial(),
        }
    }

    /// Feeds one `Bytes` chunk zero-copy into `simd-json-scanner` and appends frames directly into `out`.
    pub fn feed_chunk_into(
        &mut self,
        chunk: Bytes,
        out: &mut VecDeque<ResponseFrame>,
    ) -> Result<(), ProxyError> {
        if chunk.is_empty() {
            return Ok(());
        }
        self.session.reset_chunk_base();
        let mut cursor = 0usize;
        self.scan_active_slice(chunk, &mut cursor, out)
    }

    /// Signals EOF on the input byte stream and appends remaining frames directly into `out`.
    pub fn finish_into(&mut self, out: &mut VecDeque<ResponseFrame>) -> Result<(), ProxyError> {
        self.session.finish_input();
        let mut cursor = 0usize;
        self.scan_active_slice(Bytes::new(), &mut cursor, out)?;
        if self.state.scan_state != ScanState::AwaitTopLevel {
            return Err(ProxyError::JsonScan(
                "invalid wire response stream: finished mid-object".into(),
            ));
        }
        Ok(())
    }

    fn scan_active_slice(
        &mut self,
        head: Bytes,
        cursor: &mut usize,
        out: &mut VecDeque<ResponseFrame>,
    ) -> Result<(), ProxyError> {
        loop {
            let st = std::mem::replace(&mut self.state, ContinueState::initial());
            let cut = self.session.compute_cut(st, &head, cursor);

            match cut {
                CutResult::Error(e) => return Err(e),

                CutResult::TopLevelArray { .. } => {
                    self.phase = StreamPhase::Header {
                        pending: BytesMut::new(),
                    };
                    self.state = ContinueState::initial();
                }

                CutResult::Continue(cont) if cont.scan_state == ScanState::AwaitTopLevel => {
                    self.phase = StreamPhase::Header {
                        pending: BytesMut::new(),
                    };
                    self.state = cont.with_reset_chunk_offset();
                    return Ok(());
                }

                CutResult::Continue(cont) => {
                    let start = cont.object_start_at.min(head.len());
                    let remaining = head.slice(start..);
                    match &mut self.phase {
                        StreamPhase::Body => {
                            if !remaining.is_empty() {
                                out.push_back(ResponseFrame::Body { chunk: remaining });
                            }
                            self.state = cont.with_reset_chunk_offset();
                        }
                        StreamPhase::ErrorBody { error } => {
                            if cont.acc.error_code != error.code
                                || cont.acc.error_message != error.message
                            {
                                *error = ErrorContext {
                                    source: ErrorSource::Node,
                                    code: cont.acc.error_code,
                                    message: cont.acc.error_message.clone(),
                                };
                            }
                            if !remaining.is_empty() {
                                out.push_back(ResponseFrame::ErrorBody {
                                    chunk: remaining,
                                    error: Box::new(error.clone()),
                                });
                            }
                            self.state = cont.with_reset_chunk_offset();
                        }
                        StreamPhase::Header { pending } => {
                            if pending.is_empty()
                                && (is_header_passed(&cont.acc)
                                    || is_string_result_started(&cont, &remaining))
                            {
                                // Zero-copy fast path: emit first chunk directly without copying into `pending`!
                                let id = cont.acc.id.clone();
                                out.push_back(ResponseFrame::Header {
                                    chunk: remaining,
                                    id,
                                });
                                self.phase = StreamPhase::Body;
                            } else if pending.is_empty() && is_error_header_passed(&cont.acc) {
                                let err = ErrorContext {
                                    source: ErrorSource::Node,
                                    code: cont.acc.error_code,
                                    message: cont.acc.error_message.clone(),
                                };
                                out.push_back(ResponseFrame::ErrorHeader {
                                    chunk: remaining,
                                    error: Box::new(err.clone()),
                                });
                                self.phase = StreamPhase::ErrorBody { error: err };
                            } else {
                                pending.extend_from_slice(&remaining);
                                if is_header_passed(&cont.acc)
                                    || is_string_result_started(&cont, pending)
                                {
                                    let header_bytes = pending.split().freeze();
                                    let id = cont.acc.id.clone();
                                    out.push_back(ResponseFrame::Header {
                                        chunk: header_bytes,
                                        id,
                                    });
                                    self.phase = StreamPhase::Body;
                                } else if is_error_header_passed(&cont.acc) {
                                    let err = ErrorContext {
                                        source: ErrorSource::Node,
                                        code: cont.acc.error_code,
                                        message: cont.acc.error_message.clone(),
                                    };
                                    let header_bytes = pending.split().freeze();
                                    out.push_back(ResponseFrame::ErrorHeader {
                                        chunk: header_bytes,
                                        error: Box::new(err.clone()),
                                    });
                                    self.phase = StreamPhase::ErrorBody { error: err };
                                }
                            }
                            self.state = cont.with_reset_chunk_offset();
                        }
                    }
                    return Ok(());
                }

                CutResult::Done {
                    object_start_at,
                    object_end_at,
                    acc,
                } => {
                    let start = object_start_at.min(head.len());
                    let end = object_end_at.min(head.len()).max(start);
                    let slice = head.slice(start..end);

                    let prev_phase = std::mem::replace(
                        &mut self.phase,
                        StreamPhase::Header {
                            pending: BytesMut::new(),
                        },
                    );
                    self.state = ContinueState::initial();

                    match prev_phase {
                        StreamPhase::Body => {
                            out.push_back(ResponseFrame::BodyEnd {
                                chunk: slice,
                                id: acc.id,
                                metadata: None,
                            });
                        }
                        StreamPhase::ErrorBody { error: prev_err } => {
                            let final_err = if acc.error_code == prev_err.code
                                && acc.error_message == prev_err.message
                            {
                                prev_err
                            } else {
                                ErrorContext {
                                    source: ErrorSource::Node,
                                    code: acc.error_code,
                                    message: acc.error_message,
                                }
                            };
                            out.push_back(ResponseFrame::ErrorBodyEnd {
                                chunk: slice,
                                id: acc.id,
                                error: Box::new(final_err),
                            });
                        }
                        StreamPhase::Header { pending } => {
                            if is_header_passed(&acc) {
                                let (header_chunk, body_end_chunk) = if pending.is_empty() {
                                    let split = slice.len().saturating_sub(1);
                                    (slice.slice(..split), slice.slice(split..))
                                } else {
                                    (pending.freeze(), slice)
                                };
                                let header_id = acc
                                    .id
                                    .as_ref()
                                    .filter(|ctx| ctx.to <= header_chunk.len())
                                    .cloned();
                                out.push_back(ResponseFrame::Header {
                                    chunk: header_chunk,
                                    id: header_id,
                                });
                                out.push_back(ResponseFrame::BodyEnd {
                                    chunk: body_end_chunk,
                                    id: acc.id,
                                    metadata: None,
                                });
                            } else if acc.result_non_null == Some(false) || acc.error_non_null {
                                let err = ErrorContext {
                                    source: ErrorSource::Node,
                                    code: acc.error_code,
                                    message: acc.error_message,
                                };
                                let (header_chunk, body_end_chunk) = if pending.is_empty() {
                                    let split = slice.len().saturating_sub(1);
                                    (slice.slice(..split), slice.slice(split..))
                                } else {
                                    (pending.freeze(), slice)
                                };
                                out.push_back(ResponseFrame::ErrorHeader {
                                    chunk: header_chunk,
                                    error: Box::new(err.clone()),
                                });
                                out.push_back(ResponseFrame::ErrorBodyEnd {
                                    chunk: body_end_chunk,
                                    id: acc.id,
                                    error: Box::new(err),
                                });
                            } else {
                                let id = acc
                                    .id
                                    .map(|c| c.value)
                                    .unwrap_or(RequestId::Num(0));
                                out.push_back(ResponseFrame::lobster_error_response(
                                    id,
                                    JrpcError::internal_error(
                                        "invalid wire response: no result and/or no error",
                                        None,
                                    ),
                                ));
                            }
                        }
                    }
                }
            }
        }
    }
}

impl Default for Decoder {
    fn default() -> Self {
        Self::new()
    }
}

/// Functional stream pipe: `ByteStream -> FrameStream`.
pub fn decode(input: ByteStream) -> FrameStream {
    let stream = futures_util::stream::unfold(
        (input, Decoder::new(), VecDeque::<ResponseFrame>::new(), false),
        |(mut input, mut decoder, mut pending, mut eof)| async move {
            loop {
                if let Some(frame) = pending.pop_front() {
                    return Some((Ok(frame), (input, decoder, pending, eof)));
                }
                if eof {
                    return None;
                }
                match input.next().await {
                    Some(Ok(chunk)) => {
                        if let Err(e) = decoder.feed_chunk_into(chunk, &mut pending) {
                            eof = true;
                            return Some((Err(e), (input, decoder, pending, eof)));
                        }
                    }
                    Some(Err(e)) => {
                        eof = true;
                        return Some((Err(e), (input, decoder, pending, eof)));
                    }
                    None => {
                        eof = true;
                        if let Err(e) = decoder.finish_into(&mut pending) {
                            return Some((Err(e), (input, decoder, pending, eof)));
                        }
                    }
                }
            }
        },
    );
    Box::pin(stream)
}

/// Serializes a single `ResponseFrame` to wire bytes, injecting `BodyEnd.metadata` before `}`.
pub fn wire_bytes(frame: &ResponseFrame) -> Bytes {
    match frame {
        ResponseFrame::BodyEnd {
            chunk,
            metadata: Some(meta),
            ..
        } if !chunk.is_empty() => {
            let mut out = BytesMut::with_capacity(chunk.len() + meta.len());
            out.put_slice(&chunk[..chunk.len() - 1]);
            out.put_slice(meta);
            out.put_u8(b'}');
            out.freeze()
        }
        other => other.bytes().clone(),
    }
}

/// Functional stream pipe: `FrameStream -> ByteStream` for `Shape::Single` or `Shape::Multiple`.
pub fn encode(shape: Shape, input: FrameStream) -> ByteStream {
    match shape {
        Shape::Single => Box::pin(input.filter_map(|res| async move {
            match res {
                Ok(frame) => {
                    let b = wire_bytes(&frame);
                    if b.is_empty() { None } else { Some(Ok(b)) }
                }
                Err(e) => Some(Err(e)),
            }
        })),
        Shape::Multiple => {
            let stream = futures_util::stream::unfold(
                (input, false, false, false),
                |(mut input, mut opened, mut pending_comma, mut done)| async move {
                    if done {
                        return None;
                    }
                    loop {
                        match input.next().await {
                            Some(Ok(frame)) => {
                                let is_end = matches!(
                                    frame,
                                    ResponseFrame::BodyEnd { .. }
                                        | ResponseFrame::ErrorBodyEnd { .. }
                                );
                                let b = wire_bytes(&frame);
                                let mut out = BytesMut::with_capacity(b.len() + 2);
                                if !opened {
                                    out.put_u8(b'[');
                                    opened = true;
                                } else if pending_comma {
                                    out.put_u8(b',');
                                }
                                out.put_slice(&b);
                                pending_comma = is_end;
                                if !out.is_empty() {
                                    return Some((
                                        Ok(out.freeze()),
                                        (input, opened, pending_comma, done),
                                    ));
                                }
                            }
                            Some(Err(e)) => {
                                done = true;
                                return Some((Err(e), (input, opened, pending_comma, done)));
                            }
                            None => {
                                done = true;
                                let tail = if opened {
                                    Bytes::from_static(b"]")
                                } else {
                                    Bytes::from_static(b"[]")
                                };
                                return Some((Ok(tail), (input, opened, pending_comma, done)));
                            }
                        }
                    }
                },
            );
            Box::pin(stream)
        }
    }
}

/// Recovers from a stream error only between complete response objects.
/// Mid-object errors propagate immediately so the client never receives truncated/corrupt JSON.
pub fn recover_between_objects<F>(input: FrameStream, recover: F) -> FrameStream
where
    F: FnOnce(ProxyError, HashSet<RequestId>) -> FrameStream + Send + 'static,
{
    enum State<F> {
        Reading {
            input: FrameStream,
            in_object: bool,
            answered: HashSet<RequestId>,
            recover: Option<F>,
        },
        Recovering(FrameStream),
        Done,
    }

    let stream = futures_util::stream::unfold(
        State::Reading {
            input,
            in_object: false,
            answered: HashSet::new(),
            recover: Some(recover),
        },
        |state| async move {
            match state {
                State::Done => None,
                State::Recovering(mut fallback) => match fallback.next().await {
                    Some(item) => Some((item, State::Recovering(fallback))),
                    None => None,
                },
                State::Reading {
                    mut input,
                    mut in_object,
                    mut answered,
                    mut recover,
                } => match input.next().await {
                    Some(Ok(frame)) => {
                        match &frame {
                            ResponseFrame::Header { .. } | ResponseFrame::ErrorHeader { .. } => {
                                in_object = true;
                            }
                            ResponseFrame::BodyEnd { id, .. }
                            | ResponseFrame::ErrorBodyEnd { id, .. } => {
                                in_object = false;
                                if let Some(ctx) = id {
                                    answered.insert(ctx.value.clone());
                                }
                            }
                            _ => {}
                        }
                        Some((
                            Ok(frame),
                            State::Reading {
                                input,
                                in_object,
                                answered,
                                recover,
                            },
                        ))
                    }
                    Some(Err(e)) if in_object => Some((Err(e), State::Done)),
                    Some(Err(e)) => {
                        if let Some(f) = recover.take() {
                            let mut fb = f(e, answered);
                            match fb.next().await {
                                Some(item) => Some((item, State::Recovering(fb))),
                                None => None,
                            }
                        } else {
                            Some((Err(e), State::Done))
                        }
                    }
                    None => None,
                },
            }
        },
    );
    Box::pin(stream)
}
