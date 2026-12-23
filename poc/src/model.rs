// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

use bytes::{BufMut, Bytes, BytesMut};
use compact_str::CompactString;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use std::fmt;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ProxyError {
    #[error("JSON scan error: {0}")]
    JsonScan(String),
    #[error("HTTP error: {0}")]
    Http(String),
    #[error("Stream error: {0}")]
    Stream(String),
    #[error("Config error: {0}")]
    Config(String),
}

/// JSON-RPC 2.0 request identifier (integer or string).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(untagged)]
pub enum RequestId {
    Num(i64),
    Txt(String),
}

impl<'de> Deserialize<'de> for RequestId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct IdVisitor;
        impl<'de> serde::de::Visitor<'de> for IdVisitor {
            type Value = RequestId;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an integer or string JSON-RPC id")
            }
            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(RequestId::Num(v))
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
                i64::try_from(v)
                    .map(RequestId::Num)
                    .map_err(|_| E::custom("id integer overflow"))
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(RequestId::Txt(v.to_owned()))
            }
            fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(RequestId::Txt(v))
            }
        }
        deserializer.deserialize_any(IdVisitor)
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RequestId::Num(n) => write!(f, "{n}"),
            RequestId::Txt(s) => write!(f, "{s}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shape {
    Single,
    Multiple,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    V1,
    V2,
}

/// Single JSON-RPC 2.0 request. `method` is stored inline via `CompactString` (<=24B, 0 heap alloc)
/// and `params` is kept as raw JSON bytes to avoid re-serializing on the hot path.
#[derive(Debug, Clone)]
pub struct WireRequest {
    pub id: RequestId,
    pub method: CompactString,
    pub params: Option<Box<RawValue>>,
}

impl WireRequest {
    pub fn new(id: RequestId, method: impl Into<CompactString>, params: Option<Box<RawValue>>) -> Self {
        Self {
            id,
            method: method.into(),
            params,
        }
    }

    pub fn params_str(&self) -> Option<&str> {
        self.params.as_deref().map(RawValue::get)
    }

    /// Serializes this single call into a JSON-RPC 2.0 object without building an intermediate DOM.
    pub fn write_json(&self, out: &mut BytesMut) {
        out.put_slice(b"{\"jsonrpc\":\"2.0\",\"id\":");
        match &self.id {
            RequestId::Num(n) => out.put_slice(n.to_string().as_bytes()),
            RequestId::Txt(s) => {
                if let Ok(encoded) = serde_json::to_string(s) {
                    out.put_slice(encoded.as_bytes());
                }
            }
        }
        out.put_slice(b",\"method\":");
        if let Ok(encoded) = serde_json::to_string(&self.method) {
            out.put_slice(encoded.as_bytes());
        }
        if let Some(params) = &self.params {
            out.put_slice(b",\"params\":");
            out.put_slice(params.get().as_bytes());
        }
        out.put_u8(b'}');
    }
}

#[derive(Deserialize)]
struct RawWireRequest {
    #[serde(default)]
    jsonrpc: Option<CompactString>,
    id: RequestId,
    method: CompactString,
    #[serde(default)]
    params: Option<Box<RawValue>>,
}

impl TryFrom<RawWireRequest> for WireRequest {
    type Error = ProxyError;

    fn try_from(raw: RawWireRequest) -> Result<Self, Self::Error> {
        if let Some(ref v) = raw.jsonrpc {
            if v != "2.0" {
                return Err(ProxyError::Config(format!("unsupported jsonrpc version: {v}")));
            }
        }
        Ok(WireRequest {
            id: raw.id,
            method: raw.method,
            params: raw.params,
        })
    }
}

#[derive(Debug, Clone)]
pub struct RequestBody {
    pub shape: Shape,
    pub values: Vec<WireRequest>,
    /// Original incoming wire bytes, forwarded zero-copy when no remote mutates the request.
    pub raw: Option<Bytes>,
}

impl RequestBody {
    pub fn single(req: WireRequest) -> Self {
        Self {
            shape: Shape::Single,
            values: vec![req],
            raw: None,
        }
    }

    pub fn multiple(reqs: Vec<WireRequest>) -> Self {
        Self {
            shape: Shape::Multiple,
            values: reqs,
            raw: None,
        }
    }

    pub fn parse_bytes(bytes: &[u8]) -> Result<Self, ProxyError> {
        Self::parse_owned(Bytes::copy_from_slice(bytes))
    }

    /// Parses incoming JSON-RPC bytes with SIMD (`sonic-rs`) and retains `raw` for zero-copy forwarding.
    pub fn parse_owned(bytes: Bytes) -> Result<Self, ProxyError> {
        let trimmed = bytes
            .iter()
            .position(|b| !b.is_ascii_whitespace())
            .map(|i| &bytes[i..])
            .unwrap_or(&[]);

        match trimmed.first() {
            Some(b'[') => {
                let raw: Vec<RawWireRequest> = serde_json::from_slice(trimmed)
                    .map_err(|e| ProxyError::JsonScan(e.to_string()))?;
                if raw.is_empty() {
                    return Err(ProxyError::JsonScan("empty JSON-RPC batch".into()));
                }
                let values = raw
                    .into_iter()
                    .map(WireRequest::try_from)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Self {
                    shape: Shape::Multiple,
                    values,
                    raw: Some(bytes),
                })
            }
            Some(b'{') => {
                let raw: RawWireRequest = serde_json::from_slice(trimmed)
                    .map_err(|e| ProxyError::JsonScan(e.to_string()))?;
                Ok(Self {
                    shape: Shape::Single,
                    values: vec![WireRequest::try_from(raw)?],
                    raw: Some(bytes),
                })
            }
            _ => Err(ProxyError::JsonScan("expected JSON object or array".into())),
        }
    }

    pub fn to_json_bytes(&self) -> Bytes {
        if let Some(ref raw) = self.raw {
            return raw.clone();
        }
        let mut buf = BytesMut::with_capacity(self.values.len() * 96);
        match self.shape {
            Shape::Single => {
                if let Some(first) = self.values.first() {
                    first.write_json(&mut buf);
                }
            }
            Shape::Multiple => {
                buf.put_u8(b'[');
                for (idx, req) in self.values.iter().enumerate() {
                    if idx > 0 {
                        buf.put_u8(b',');
                    }
                    req.write_json(&mut buf);
                }
                buf.put_u8(b']');
            }
        }
        buf.freeze()
    }
}

#[derive(Debug, Clone)]
pub struct RpcRequest {
    pub body: RequestBody,
    pub metadata: BTreeMap<String, String>,
}

impl RpcRequest {
    pub fn new(body: RequestBody) -> Self {
        Self {
            body,
            metadata: BTreeMap::new(),
        }
    }

    pub fn with_metadata(body: RequestBody, metadata: BTreeMap<String, String>) -> Self {
        Self { body, metadata }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JrpcError {
    pub code: i32,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

impl JrpcError {
    pub const METHOD_NOT_FOUND: i32 = -32601;
    pub const INTERNAL_ERROR: i32 = -32603;
    pub const RATE_LIMITED: i32 = -32005;

    pub fn internal_error(message: impl Into<String>, data: Option<serde_json::Value>) -> Self {
        Self {
            code: Self::INTERNAL_ERROR,
            message: message.into(),
            data,
        }
    }

    pub fn method_not_found(method: &str) -> Self {
        Self {
            code: Self::METHOD_NOT_FOUND,
            message: format!("Method not found: {method}"),
            data: None,
        }
    }

    pub fn rate_limited(limit: u64, reset_at_secs: u64, retry_after_secs: u64) -> Self {
        Self {
            code: Self::RATE_LIMITED,
            message: "Lobster rate limit exhausted".into(),
            data: Some(serde_json::json!({
                "limit": limit,
                "resetAt": reset_at_secs,
                "retryAfter": retry_after_secs,
            })),
        }
    }
}

/// Byte span `[from, to)` of the `"id":value` member relative to the start of the root JSON object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdContext {
    pub value: RequestId,
    pub from: usize,
    pub to: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorSource {
    Node,
    Lobster(String),
    Policy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorContext {
    pub source: ErrorSource,
    pub code: Option<i32>,
    pub message: Option<String>,
}

/// Zero-copy streaming JSON-RPC response frame (direct analogue to Scala's `ResponseFrame`).
/// Cold `ErrorContext` is boxed so hot `Header`/`Body`/`BodyEnd` frames stay compact in L1 cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResponseFrame {
    Header {
        chunk: Bytes,
        id: Option<IdContext>,
    },
    Body {
        chunk: Bytes,
    },
    BodyEnd {
        chunk: Bytes,
        id: Option<IdContext>,
        metadata: Option<Bytes>,
    },
    ErrorHeader {
        chunk: Bytes,
        error: Box<ErrorContext>,
    },
    ErrorBody {
        chunk: Bytes,
        error: Box<ErrorContext>,
    },
    ErrorBodyEnd {
        chunk: Bytes,
        id: Option<IdContext>,
        error: Box<ErrorContext>,
    },
}

impl ResponseFrame {
    pub fn is_error(&self) -> bool {
        matches!(
            self,
            Self::ErrorHeader { .. } | Self::ErrorBody { .. } | Self::ErrorBodyEnd { .. }
        )
    }

    pub fn bytes(&self) -> &Bytes {
        match self {
            Self::Header { chunk, .. }
            | Self::Body { chunk }
            | Self::BodyEnd { chunk, .. }
            | Self::ErrorHeader { chunk, .. }
            | Self::ErrorBody { chunk, .. }
            | Self::ErrorBodyEnd { chunk, .. } => chunk,
        }
    }

    pub fn byte_size(&self) -> usize {
        self.bytes().len()
    }

    pub fn lobster_error_response(id: RequestId, error: JrpcError) -> Self {
        let source = ErrorSource::Lobster(error.message.clone());
        Self::error_response(id, error, source)
    }

    pub fn policy_error_response(id: RequestId, error: JrpcError) -> Self {
        Self::error_response(id, error, ErrorSource::Policy)
    }

    fn error_response(id: RequestId, error: JrpcError, source: ErrorSource) -> Self {
        let json = serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": error,
        });
        let raw = Bytes::from(serde_json::to_vec(&json).unwrap_or_default());
        Self::ErrorBodyEnd {
            chunk: raw,
            id: Some(IdContext {
                value: id,
                from: 0,
                to: 0,
            }),
            error: Box::new(ErrorContext {
                source,
                code: Some(error.code),
                message: Some(error.message),
            }),
        }
    }

    /// Splices `id` into `chunk` at byte range `[from, to)` without re-parsing JSON.
    pub fn splice_id(chunk: &Bytes, from: usize, to: usize, id: &RequestId) -> (Bytes, IdContext) {
        let new_id = match id {
            RequestId::Num(v) => format!("\"id\":{v}"),
            RequestId::Txt(v) => format!("\"id\":{}", serde_json::to_string(v).unwrap_or_default()),
        };
        let new_id_bytes = new_id.as_bytes();
        let mut out = BytesMut::with_capacity(chunk.len() - (to - from) + new_id_bytes.len());
        out.put_slice(&chunk[..from]);
        out.put_slice(new_id_bytes);
        out.put_slice(&chunk[to..]);
        let ctx = IdContext {
            value: id.clone(),
            from,
            to: from + new_id_bytes.len(),
        };
        (out.freeze(), ctx)
    }

    /// Synthesizes `[Header(empty), BodyEnd(patched)]` from cached raw bytes without re-parsing.
    pub fn with_id(
        bytes: &Bytes,
        bounds: (usize, usize),
        id: &RequestId,
        metadata: Option<Bytes>,
    ) -> [ResponseFrame; 2] {
        let (patched, ctx) = Self::splice_id(bytes, bounds.0, bounds.1, id);
        [
            ResponseFrame::Header {
                chunk: Bytes::new(),
                id: None,
            },
            ResponseFrame::BodyEnd {
                chunk: patched,
                id: Some(ctx),
                metadata,
            },
        ]
    }
}
