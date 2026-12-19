// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

//! Precomputed immutable topology DAG (`enum Remote` wrapped in `Arc<Remote>`).
//!
//! All routing tables, regexes, weighted schedules, HTTP pools, caches, and token buckets
//! are compiled once at startup. Request dispatch is static enum matching (zero vtables on
//! standard remotes) and streams `ResponseFrame`s with zero-copy `Bytes`.

use crate::desc::{MethodFilterMode, SwitchHealthMode};
use crate::model::{
    ErrorSource, IdContext, JrpcError, ProxyError, RequestBody, RequestId, ResponseFrame,
    RpcRequest, Shape, Version, WireRequest,
};
use crate::streams::FrameStream;
use bytes::{BufMut, Bytes, BytesMut};
use dashmap::DashMap;
use futures_util::StreamExt;
use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::{Method, Request, Uri};
use http_body_util::Full;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use moka::future::Cache;
use regex::Regex;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

pub type HttpClient = Client<HttpsConnector<HttpConnector>, Full<Bytes>>;

pub fn build_http_client() -> HttpClient {
    let mut http = HttpConnector::new();
    http.set_nodelay(true);
    http.enforce_http(false);
    let https = HttpsConnectorBuilder::new()
        .with_webpki_roots()
        .https_or_http()
        .enable_http1()
        .wrap_connector(http);
    Client::builder(TokioExecutor::new())
        .pool_max_idle_per_host(1024)
        .http1_writev(true)
        .http1_max_buf_size(32 * 1024)
        .build(https)
}

/// Health check handle (static or atomic flag updated by background probes).
#[derive(Clone)]
pub enum Check {
    Always,
    Never,
    Flag(Arc<AtomicBool>),
    Any(Vec<Check>),
    All(Vec<Check>),
}

impl Check {
    pub fn is_healthy(&self) -> bool {
        match self {
            Check::Always => true,
            Check::Never => false,
            Check::Flag(f) => f.load(Ordering::Relaxed),
            Check::Any(cs) => cs.iter().any(Check::is_healthy),
            Check::All(cs) => cs.iter().all(Check::is_healthy),
        }
    }
}

pub type CustomHandler =
    Arc<dyn Fn(RpcRequest) -> FrameStream + Send + Sync + 'static>;

/// Closed ADT representing every precompiled node in the Lobster topology DAG.
pub enum Remote {
    Http(HttpRemote),
    Switch(SwitchRemote),
    QueryParamSwitch(QueryParamSwitchRemote),
    LoadBalancer(LoadBalancerRemote),
    Fallback(FallbackRemote),
    Cache(CachedRemote),
    Coalesce(CoalesceRemote),
    Backpressure(BackpressureRemote),
    MethodFilter(MethodFilterRemote),
    Rewrite(RewriteRemote),
    Deny,
    /// Hook for unit tests / mock backends.
    Custom {
        handler: CustomHandler,
        check: Check,
    },
}

impl Remote {
    pub fn unavailable(body: &RequestBody) -> FrameStream {
        let frames: Vec<_> = body
            .values
            .iter()
            .map(|req| {
                Ok(ResponseFrame::lobster_error_response(
                    req.id.clone(),
                    JrpcError::internal_error("No remote available", None),
                ))
            })
            .collect();
        Box::pin(futures_util::stream::iter(frames))
    }

    pub fn health_check(&self) -> Check {
        match self {
            Remote::Http(r) => r.check.clone(),
            Remote::Switch(r) => r.health_check(),
            Remote::QueryParamSwitch(r) => r.health_check(),
            Remote::LoadBalancer(r) => r.health_check(),
            Remote::Fallback(r) => Check::Any(vec![
                r.primary.health_check(),
                r.fallback.health_check(),
            ]),
            Remote::Cache(r) => r.inner.health_check(),
            Remote::Coalesce(r) => r.inner.health_check(),
            Remote::Backpressure(r) => r.inner.health_check(),
            Remote::MethodFilter(r) => r.inner.health_check(),
            Remote::Rewrite(r) => r.inner.health_check(),
            Remote::Deny => Check::Always,
            Remote::Custom { check, .. } => check.clone(),
        }
    }

    pub fn call(&self, req: RpcRequest) -> FrameStream {
        match self {
            Remote::Http(r) => r.call(req),
            Remote::Switch(r) => r.call(req),
            Remote::QueryParamSwitch(r) => r.call(req),
            Remote::LoadBalancer(r) => r.call(req),
            Remote::Fallback(r) => r.call(req),
            Remote::Cache(r) => r.call(req),
            Remote::Coalesce(r) => r.call(req),
            Remote::Backpressure(r) => r.call(req),
            Remote::MethodFilter(r) => r.call(req),
            Remote::Rewrite(r) => r.call(req),
            Remote::Deny => deny_call(&req.body),
            Remote::Custom { handler, .. } => handler(req),
        }
    }
}

fn deny_call(body: &RequestBody) -> FrameStream {
    let frames: Vec<_> = body
        .values
        .iter()
        .map(|wr| {
            Ok(ResponseFrame::policy_error_response(
                wr.id.clone(),
                JrpcError::method_not_found(&wr.method),
            ))
        })
        .collect();
    Box::pin(futures_util::stream::iter(frames))
}

// ---------------------------------------------------------------------------
// HttpRemote
// ---------------------------------------------------------------------------

pub struct HttpRemote {
    pub client: HttpClient,
    pub uri: Uri,
    pub auth_header: Option<http::HeaderValue>,
    pub check: Check,
    pub version: Version,
    pub name: String,
    pub origin_meta: Option<Bytes>,
    pub retries: usize,
}

impl HttpRemote {
    pub fn new(
        client: HttpClient,
        uri: Uri,
        auth_header: Option<http::HeaderValue>,
        check: Check,
        version: Version,
        name: String,
        expose_metadata: bool,
    ) -> Self {
        let origin_meta = expose_metadata.then(|| {
            Bytes::from(format!(
                r#", "__metadata": {{"__lobster_origin": "{name}"}}"#
            ))
        });
        Self {
            client,
            uri,
            auth_header,
            check,
            version,
            name,
            origin_meta,
            retries: 5,
        }
    }

    fn call(&self, req: RpcRequest) -> FrameStream {
        let client = self.client.clone();
        let uri = self.uri.clone();
        let auth_header = self.auth_header.clone();
        let version = self.version;
        let origin_meta = self.origin_meta.clone();
        let retries = self.retries;
        let body_bytes = req.body.to_json_bytes();
        let ids: Vec<RequestId> = req.body.values.iter().map(|v| v.id.clone()).collect();

        let fut = async move {
            let mut last_err = None;
            for attempt in 0..=retries {
                let mut builder = Request::builder()
                    .method(Method::POST)
                    .uri(&uri)
                    .header(CONTENT_TYPE, "application/json");
                if let Some(ref auth) = auth_header {
                    builder = builder.header(AUTHORIZATION, auth.clone());
                }
                let http_req = match builder.body(Full::new(body_bytes.clone())) {
                    Ok(r) => r,
                    Err(e) => {
                        return Box::pin(futures_util::stream::once(async move {
                            Err(ProxyError::Http(e.to_string()))
                        })) as FrameStream;
                    }
                };

                match client.request(http_req).await {
                    Ok(resp) => {
                        let status = resp.status();
                        let incoming = resp.into_body();
                        return Box::pin(HttpFrameStream::new(
                            incoming,
                            version,
                            origin_meta,
                            status,
                            ids,
                        )) as FrameStream;
                    }
                    Err(e) => {
                        last_err = Some(e.to_string());
                        if attempt < retries {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            }

            let err_msg = last_err.unwrap_or_else(|| "unknown error".into());
            let frames: Vec<_> = ids
                .into_iter()
                .map(|id| {
                    Ok(ResponseFrame::lobster_error_response(
                        id,
                        JrpcError::internal_error(
                            "Lobster upstream call failed",
                            Some(serde_json::Value::String(err_msg.clone())),
                        ),
                    ))
                })
                .collect();
            Box::pin(futures_util::stream::iter(frames)) as FrameStream
        };

        Box::pin(futures_util::stream::once(fut).flatten())
    }
}

/// Single flat `Stream` driving `hyper::body::Incoming` directly into `Decoder`
/// with inline V1/metadata patching and between-object error recovery (0 intermediate Vec/HashSet on single requests).
struct HttpFrameStream {
    incoming: hyper::body::Incoming,
    decoder: crate::streams::Decoder,
    pending: std::collections::VecDeque<ResponseFrame>,
    version: Version,
    origin_meta: Option<Bytes>,
    status: http::StatusCode,
    ids: Vec<RequestId>,
    /// Allocated lazily only for multi-call batches (`ids.len() > 1`).
    answered: Option<HashSet<RequestId>>,
    answered_single: bool,
    in_object: bool,
    emitted_any: bool,
    eof: bool,
}

impl HttpFrameStream {
    fn new(
        incoming: hyper::body::Incoming,
        version: Version,
        origin_meta: Option<Bytes>,
        status: http::StatusCode,
        ids: Vec<RequestId>,
    ) -> Self {
        let answered = (ids.len() > 1).then(|| HashSet::with_capacity(ids.len()));
        Self {
            incoming,
            decoder: crate::streams::Decoder::new(),
            pending: std::collections::VecDeque::new(),
            version,
            origin_meta,
            status,
            ids,
            answered,
            answered_single: false,
            in_object: false,
            emitted_any: false,
            eof: false,
        }
    }

    fn patch_frame(&self, frame: ResponseFrame) -> ResponseFrame {
        let frame = match self.version {
            Version::V2 => frame,
            Version::V1 => match frame {
                ResponseFrame::Header { chunk, id } => ResponseFrame::Header {
                    chunk: patch_v1_prefix(&chunk),
                    id: shift_id(id),
                },
                ResponseFrame::ErrorHeader { chunk, error }
                    if error.source == ErrorSource::Node =>
                {
                    ResponseFrame::ErrorHeader {
                        chunk: patch_v1_prefix(&chunk),
                        error,
                    }
                }
                ResponseFrame::BodyEnd {
                    chunk,
                    id,
                    metadata,
                } => ResponseFrame::BodyEnd {
                    chunk,
                    id: shift_id(id),
                    metadata,
                },
                ResponseFrame::ErrorBodyEnd { chunk, id, error }
                    if error.source == ErrorSource::Node =>
                {
                    ResponseFrame::ErrorBodyEnd {
                        chunk,
                        id: shift_id(id),
                        error,
                    }
                }
                other => other,
            },
        };
        match (&self.origin_meta, frame) {
            (
                Some(meta),
                ResponseFrame::BodyEnd {
                    chunk,
                    id,
                    metadata: _,
                },
            ) => ResponseFrame::BodyEnd {
                chunk,
                id,
                metadata: Some(meta.clone()),
            },
            (_, other) => other,
        }
    }

    #[cold]
    #[inline(never)]
    fn enqueue_fallback_errors(&mut self, message: String, detail: String) {
        let ids = std::mem::take(&mut self.ids);
        for id in ids {
            let already = match &self.answered {
                Some(set) => set.contains(&id),
                None => self.answered_single,
            };
            if !already {
                self.pending.push_back(ResponseFrame::lobster_error_response(
                    id,
                    JrpcError::internal_error(
                        message.clone(),
                        Some(serde_json::Value::String(detail.clone())),
                    ),
                ));
            }
        }
    }

    fn track_and_patch(&mut self, raw: ResponseFrame) -> ResponseFrame {
        let frame = self.patch_frame(raw);
        self.emitted_any = true;
        match &frame {
            ResponseFrame::Header { .. } | ResponseFrame::ErrorHeader { .. } => {
                self.in_object = true;
            }
            ResponseFrame::BodyEnd { id, .. } | ResponseFrame::ErrorBodyEnd { id, .. } => {
                self.in_object = false;
                if let Some(ref mut set) = self.answered {
                    if let Some(ctx) = id {
                        set.insert(ctx.value.clone());
                    }
                } else {
                    self.answered_single = true;
                }
            }
            _ => {}
        }
        frame
    }
}

impl futures_core::Stream for HttpFrameStream {
    type Item = Result<ResponseFrame, ProxyError>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use hyper::body::Body;
        use std::task::Poll;

        let this = self.get_mut();
        loop {
            if let Some(raw) = this.pending.pop_front() {
                let frame = this.track_and_patch(raw);
                return Poll::Ready(Some(Ok(frame)));
            }
            if this.eof {
                return Poll::Ready(None);
            }

            match std::pin::Pin::new(&mut this.incoming).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(frame))) => {
                    if let Ok(chunk) = frame.into_data() {
                        if let Err(e) = this.decoder.feed_chunk_into(chunk, &mut this.pending) {
                            this.eof = true;
                            if this.in_object {
                                return Poll::Ready(Some(Err(e)));
                            }
                            let msg = if this.status.is_success() {
                                "Lobster upstream call failed".to_owned()
                            } else {
                                format!("Upstream returned {}", this.status.as_u16())
                            };
                            this.enqueue_fallback_errors(msg, e.to_string());
                        }
                    }
                }
                Poll::Ready(Some(Err(e))) => {
                    this.eof = true;
                    if this.in_object {
                        return Poll::Ready(Some(Err(ProxyError::Http(e.to_string()))));
                    }
                    this.enqueue_fallback_errors(
                        "Lobster upstream call failed".to_owned(),
                        e.to_string(),
                    );
                }
                Poll::Ready(None) => {
                    this.eof = true;
                    match this.decoder.finish_into(&mut this.pending) {
                        Ok(()) => {
                            if !this.status.is_success()
                                && !this.emitted_any
                                && this.pending.is_empty()
                            {
                                let code = this.status.as_u16();
                                let reason = this
                                    .status
                                    .canonical_reason()
                                    .unwrap_or("error")
                                    .to_owned();
                                this.enqueue_fallback_errors(
                                    format!("Upstream returned {code}"),
                                    reason,
                                );
                            }
                        }
                        Err(e) => {
                            if this.in_object {
                                return Poll::Ready(Some(Err(e)));
                            }
                            let msg = if this.status.is_success() {
                                "Lobster upstream call failed".to_owned()
                            } else {
                                format!("Upstream returned {}", this.status.as_u16())
                            };
                            this.enqueue_fallback_errors(msg, e.to_string());
                        }
                    }
                }
            }
        }
    }
}

const V1_PREFIX: &[u8] = br#"{"jsonrpc":"2.0","#;
const V1_SHIFT: usize = V1_PREFIX.len() - 1;

fn patch_v1_prefix(chunk: &Bytes) -> Bytes {
    if chunk.is_empty() {
        return chunk.clone();
    }
    let mut out = BytesMut::with_capacity(V1_PREFIX.len() + chunk.len() - 1);
    out.put_slice(V1_PREFIX);
    out.put_slice(&chunk[1..]);
    out.freeze()
}

fn shift_id(id: Option<IdContext>) -> Option<IdContext> {
    id.map(|ctx| IdContext {
        value: ctx.value,
        from: ctx.from + V1_SHIFT,
        to: ctx.to + V1_SHIFT,
    })
}

// ---------------------------------------------------------------------------
// Switch (Exact or Regexp method routing)
// ---------------------------------------------------------------------------

pub enum SwitchTable {
    Exact(HashMap<String, Arc<Remote>>),
    Regexp(Vec<(Regex, Arc<Remote>)>),
}

pub struct SwitchRemote {
    pub table: SwitchTable,
    pub default: Arc<Remote>,
    pub health_mode: SwitchHealthMode,
}

impl SwitchRemote {
    pub fn exact(
        branches: Vec<(String, Arc<Remote>)>,
        default: Arc<Remote>,
        health_mode: SwitchHealthMode,
    ) -> Self {
        Self {
            table: SwitchTable::Exact(branches.into_iter().collect()),
            default,
            health_mode,
        }
    }

    pub fn regexp(
        branches: Vec<(String, Arc<Remote>)>,
        default: Arc<Remote>,
        health_mode: SwitchHealthMode,
    ) -> Result<Self, ProxyError> {
        let compiled = branches
            .into_iter()
            .map(|(pat, r)| {
                Regex::new(&format!("^(?:{pat})$"))
                    .map(|re| (re, r))
                    .map_err(|e| ProxyError::Config(format!("invalid switch regex {pat}: {e}")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            table: SwitchTable::Regexp(compiled),
            default,
            health_mode,
        })
    }

    fn resolve(&self, method: &str) -> &Arc<Remote> {
        match &self.table {
            SwitchTable::Exact(map) => map.get(method).unwrap_or(&self.default),
            SwitchTable::Regexp(list) => list
                .iter()
                .find(|(re, _)| re.is_match(method))
                .map(|(_, r)| r)
                .unwrap_or(&self.default),
        }
    }

    fn health_check(&self) -> Check {
        let all_checks = || {
            let mut v: Vec<Check> = match &self.table {
                SwitchTable::Exact(m) => m.values().map(|r| r.health_check()).collect(),
                SwitchTable::Regexp(l) => l.iter().map(|(_, r)| r.health_check()).collect(),
            };
            v.push(self.default.health_check());
            v
        };
        match self.health_mode {
            SwitchHealthMode::AlwaysEnabled => Check::Always,
            SwitchHealthMode::AnyHealthy => Check::Any(all_checks()),
            SwitchHealthMode::AllHealthy => Check::All(all_checks()),
        }
    }

    fn call(&self, req: RpcRequest) -> FrameStream {
        if req.body.shape == Shape::Single {
            let target = self.resolve(&req.body.values[0].method);
            return target.call(req);
        }

        // Batch: group calls by target `Arc<Remote>` pointer so each backend gets one sub-batch.
        let mut groups: Vec<(Arc<Remote>, Vec<WireRequest>)> = Vec::new();
        for wr in req.body.values {
            let target = Arc::clone(self.resolve(&wr.method));
            if let Some((_, bucket)) = groups.iter_mut().find(|(r, _)| Arc::ptr_eq(r, &target)) {
                bucket.push(wr);
            } else {
                groups.push((target, vec![wr]));
            }
        }

        let metadata = req.metadata;
        let streams: Vec<FrameStream> = groups
            .into_iter()
            .map(|(remote, items)| {
                let body = if items.len() == 1 {
                    RequestBody::single(items.into_iter().next().unwrap())
                } else {
                    RequestBody::multiple(items)
                };
                remote.call(RpcRequest::with_metadata(body, metadata.clone()))
            })
            .collect();

        if streams.len() == 1 {
            return streams.into_iter().next().unwrap();
        }

        // Dispatch heterogeneous sub-batches concurrently while keeping each JSON-RPC object atomic
        // (direct analogue to Scala's `rpcObjectSyncPipe(sem)` + `parJoinUnbounded`).
        let (tx, mut rx) = mpsc::channel::<Result<ResponseFrame, ProxyError>>(64);
        let obj_lock = Arc::new(tokio::sync::Mutex::new(()));
        for mut s in streams {
            let tx = tx.clone();
            let obj_lock = Arc::clone(&obj_lock);
            tokio::spawn(async move {
                let mut guard: Option<tokio::sync::OwnedMutexGuard<()>> = None;
                while let Some(item) = s.next().await {
                    let is_start = matches!(
                        item,
                        Ok(ResponseFrame::Header { .. } | ResponseFrame::ErrorHeader { .. })
                    );
                    let is_end = matches!(
                        item,
                        Ok(ResponseFrame::BodyEnd { .. } | ResponseFrame::ErrorBodyEnd { .. })
                    );
                    if is_start && guard.is_none() {
                        guard = Some(Arc::clone(&obj_lock).lock_owned().await);
                    }
                    let send_err = tx.send(item).await.is_err();
                    if is_end || send_err {
                        guard = None;
                    }
                    if send_err {
                        break;
                    }
                }
            });
        }
        drop(tx);

        Box::pin(futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx)))
    }
}

// ---------------------------------------------------------------------------
// QueryParamSwitch
// ---------------------------------------------------------------------------

pub struct QueryParamSwitchRemote {
    pub key: String,
    pub branches: HashMap<String, Arc<Remote>>,
    pub default: Arc<Remote>,
    pub health_mode: SwitchHealthMode,
}

impl QueryParamSwitchRemote {
    fn health_check(&self) -> Check {
        let all_checks = || {
            let mut v: Vec<Check> = self.branches.values().map(|r| r.health_check()).collect();
            v.push(self.default.health_check());
            v
        };
        match self.health_mode {
            SwitchHealthMode::AlwaysEnabled => Check::Always,
            SwitchHealthMode::AnyHealthy => Check::Any(all_checks()),
            SwitchHealthMode::AllHealthy => Check::All(all_checks()),
        }
    }

    fn call(&self, req: RpcRequest) -> FrameStream {
        let target = req
            .metadata
            .get(&self.key)
            .and_then(|v| self.branches.get(v))
            .unwrap_or(&self.default);
        target.call(req)
    }
}

// ---------------------------------------------------------------------------
// LoadBalancer (Weighted Round-Robin with GCD normalization, lock-free)
// ---------------------------------------------------------------------------

/// Cache-line-aligned wrapper (128B covers both x86_64 64B and Apple Silicon 128B L1 lines)
/// to prevent false sharing between hot write-mostly atomics and read-only neighbor fields.
#[repr(align(128))]
struct CachePadded<T>(T);

pub struct LoadBalancerRemote {
    schedule: Vec<Arc<Remote>>,
    cursor: CachePadded<AtomicUsize>,
}

impl LoadBalancerRemote {
    pub fn new(entries: Vec<(Arc<Remote>, usize)>) -> Self {
        let non_zero: Vec<(Arc<Remote>, usize)> =
            entries.into_iter().filter(|(_, w)| *w > 0).collect();
        let g = non_zero
            .iter()
            .map(|(_, w)| *w)
            .reduce(gcd)
            .unwrap_or(1)
            .max(1);
        let mut schedule = Vec::new();
        for (remote, weight) in non_zero {
            let normalized = (weight / g).max(1);
            for _ in 0..normalized {
                schedule.push(Arc::clone(&remote));
            }
        }
        Self {
            schedule,
            cursor: CachePadded(AtomicUsize::new(0)),
        }
    }

    fn health_check(&self) -> Check {
        Check::Any(self.schedule.iter().map(|r| r.health_check()).collect())
    }

    fn call(&self, req: RpcRequest) -> FrameStream {
        let len = self.schedule.len();
        if len == 0 {
            return Remote::unavailable(&req.body);
        }
        for _ in 0..len {
            let idx = self.cursor.0.fetch_add(1, Ordering::Relaxed) % len;
            let candidate = &self.schedule[idx];
            if candidate.health_check().is_healthy() {
                return candidate.call(req);
            }
        }
        Remote::unavailable(&req.body)
    }
}

fn gcd(mut a: usize, mut b: usize) -> usize {
    while b != 0 {
        let t = b;
        b = a % b;
        a = t;
    }
    a
}

// ---------------------------------------------------------------------------
// Fallback
// ---------------------------------------------------------------------------

pub struct FallbackRemote {
    pub primary: Arc<Remote>,
    pub fallback: Arc<Remote>,
}

impl FallbackRemote {
    fn call(&self, req: RpcRequest) -> FrameStream {
        if self.primary.health_check().is_healthy() {
            self.primary.call(req)
        } else {
            self.fallback.call(req)
        }
    }
}

// ---------------------------------------------------------------------------
// MethodFilter
// ---------------------------------------------------------------------------

pub struct MethodFilterRemote {
    pub inner: Arc<Remote>,
    pub mode: MethodFilterMode,
    patterns: Vec<Regex>,
}

impl MethodFilterRemote {
    pub fn new(
        inner: Arc<Remote>,
        mode: MethodFilterMode,
        patterns: Vec<String>,
    ) -> Result<Self, ProxyError> {
        let compiled = patterns
            .into_iter()
            .map(|p| {
                Regex::new(&format!("^(?:{p})$"))
                    .map_err(|e| ProxyError::Config(format!("invalid method filter regex {p}: {e}")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            inner,
            mode,
            patterns: compiled,
        })
    }

    fn is_allowed(&self, method: &str) -> bool {
        let matched = self.patterns.iter().any(|re| re.is_match(method));
        match self.mode {
            MethodFilterMode::Allow => matched,
            MethodFilterMode::Deny => !matched,
        }
    }

    fn call(&self, req: RpcRequest) -> FrameStream {
        let (allowed, refused): (Vec<_>, Vec<_>) = req
            .body
            .values
            .into_iter()
            .partition(|wr| self.is_allowed(&wr.method));

        let refusal_frames: Vec<_> = refused
            .into_iter()
            .map(|wr| {
                Ok(ResponseFrame::policy_error_response(
                    wr.id,
                    JrpcError::method_not_found(&wr.method),
                ))
            })
            .collect();

        if allowed.is_empty() {
            return Box::pin(futures_util::stream::iter(refusal_frames));
        }

        let next_body = if req.body.shape == Shape::Single {
            RequestBody::single(allowed.into_iter().next().unwrap())
        } else {
            RequestBody::multiple(allowed)
        };
        let forwarded = self
            .inner
            .call(RpcRequest::with_metadata(next_body, req.metadata));

        if refusal_frames.is_empty() {
            forwarded
        } else {
            Box::pin(futures_util::stream::iter(refusal_frames).chain(forwarded))
        }
    }
}

// ---------------------------------------------------------------------------
// Rewrite
// ---------------------------------------------------------------------------

pub struct RewriteRemote {
    pub inner: Arc<Remote>,
    pub mapping: HashMap<String, String>,
}

impl RewriteRemote {
    fn call(&self, mut req: RpcRequest) -> FrameStream {
        let mut mutated = false;
        for wr in &mut req.body.values {
            if let Some(mapped) = self.mapping.get(wr.method.as_str()) {
                wr.method = mapped.as_str().into();
                mutated = true;
            }
        }
        if mutated {
            req.body.raw = None;
        }
        self.inner.call(req)
    }
}

// ---------------------------------------------------------------------------
// Backpressure (Atomic TokenBucket)
// ---------------------------------------------------------------------------

pub struct TokenBucket {
    capacity: u64,
    interval: Duration,
    next_refill_epoch_secs: AtomicU64,
    /// Isolated on its own cache line so concurrent `try_acquire` CAS writes don't invalidate `capacity`/`interval`.
    tokens: CachePadded<AtomicU64>,
}

impl TokenBucket {
    pub fn new(capacity: u64, interval: Duration) -> Arc<Self> {
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let bucket = Arc::new(Self {
            capacity,
            interval,
            next_refill_epoch_secs: AtomicU64::new(now_secs + interval.as_secs()),
            tokens: CachePadded(AtomicU64::new(capacity)),
        });
        let weak = Arc::downgrade(&bucket);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                loop {
                    tokio::time::sleep(interval).await;
                    let Some(b) = weak.upgrade() else {
                        break;
                    };
                    b.refill();
                }
            });
        }
        bucket
    }

    pub fn refill(&self) {
        self.tokens.0.store(self.capacity, Ordering::Release);
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        self.next_refill_epoch_secs
            .store(now_secs + self.interval.as_secs(), Ordering::Release);
    }

    /// Atomically debits `cost` tokens all-or-nothing.
    pub fn try_acquire(&self, cost: u64) -> Result<(), (u64, u64, u64)> {
        let mut current = self.tokens.0.load(Ordering::Acquire);
        loop {
            if current < cost {
                let reset_at = self.next_refill_epoch_secs.load(Ordering::Acquire);
                let now_secs = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let retry_after = reset_at.saturating_sub(now_secs);
                return Err((self.capacity, reset_at, retry_after));
            }
            match self.tokens.0.compare_exchange_weak(
                current,
                current - cost,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => current = actual,
            }
        }
    }
}

pub struct BackpressureRemote {
    pub inner: Arc<Remote>,
    pub bucket: Arc<TokenBucket>,
}

impl BackpressureRemote {
    fn call(&self, req: RpcRequest) -> FrameStream {
        let cost = req.body.values.len() as u64;
        match self.bucket.try_acquire(cost) {
            Ok(()) => self.inner.call(req),
            Err((limit, reset_at, retry_after)) => {
                let frames: Vec<_> = req
                    .body
                    .values
                    .into_iter()
                    .map(|wr| {
                        Ok(ResponseFrame::lobster_error_response(
                            wr.id,
                            JrpcError::rate_limited(limit, reset_at, retry_after),
                        ))
                    })
                    .collect();
                Box::pin(futures_util::stream::iter(frames))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Cache (moka async byte-bounded cache with zero-parse ID splicing)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    method: compact_str::CompactString,
    params: Option<String>,
    metadata: BTreeMap<String, String>,
}

impl CacheKey {
    fn from_req(wr: &WireRequest, metadata: &BTreeMap<String, String>) -> Self {
        Self {
            method: wr.method.clone(),
            params: wr.params_str().map(ToOwned::to_owned),
            metadata: metadata.clone(),
        }
    }
}

#[derive(Debug, Clone)]
struct CachedEntry {
    bytes: Bytes,
    id_bounds: (usize, usize),
    metadata: Option<Bytes>,
}

pub struct CachedRemote {
    pub inner: Arc<Remote>,
    cache: Cache<CacheKey, CachedEntry>,
    max_bytes: u64,
}

impl CachedRemote {
    pub fn new(inner: Arc<Remote>, max_bytes: u64, ttl: Duration) -> Self {
        let cache = Cache::builder()
            .max_capacity(max_bytes)
            .weigher(|_k: &CacheKey, v: &CachedEntry| v.bytes.len().min(u32::MAX as usize) as u32)
            .time_to_live(ttl)
            .build();
        Self {
            inner,
            cache,
            max_bytes,
        }
    }

    fn call(&self, req: RpcRequest) -> FrameStream {
        // Duplicate IDs in a batch make response correlation ambiguous -> bypass cache.
        if req.body.shape == Shape::Multiple {
            let unique: HashSet<&RequestId> = req.body.values.iter().map(|w| &w.id).collect();
            if unique.len() != req.body.values.len() {
                return self.inner.call(req);
            }
        }

        let inner = Arc::clone(&self.inner);
        let cache = self.cache.clone();
        let max_bytes = self.max_bytes;

        let fut = async move {
            let mut hit_frames: Vec<Result<ResponseFrame, ProxyError>> = Vec::new();
            let mut misses: Vec<(WireRequest, CacheKey)> = Vec::new();

            for wr in req.body.values {
                let key = CacheKey::from_req(&wr, &req.metadata);
                if let Some(entry) = cache.get(&key).await {
                    for f in ResponseFrame::with_id(&entry.bytes, entry.id_bounds, &wr.id, entry.metadata) {
                        hit_frames.push(Ok(f));
                    }
                } else {
                    misses.push((wr, key));
                }
            }

            if misses.is_empty() {
                return Box::pin(futures_util::stream::iter(hit_frames)) as FrameStream;
            }

            let key_by_id: HashMap<RequestId, CacheKey> = misses
                .iter()
                .map(|(wr, key)| (wr.id.clone(), key.clone()))
                .collect();
            let miss_reqs: Vec<WireRequest> = misses.into_iter().map(|(wr, _)| wr).collect();
            let miss_body = if miss_reqs.len() == 1 {
                RequestBody::single(miss_reqs.into_iter().next().unwrap())
            } else {
                RequestBody::multiple(miss_reqs)
            };

            let upstream = inner.call(RpcRequest::with_metadata(miss_body, req.metadata));
            let recording = record_into_cache(upstream, cache, key_by_id, max_bytes);

            if hit_frames.is_empty() {
                recording
            } else {
                Box::pin(futures_util::stream::iter(hit_frames).chain(recording))
            }
        };

        Box::pin(futures_util::stream::once(fut).flatten())
    }
}

fn record_into_cache(
    input: FrameStream,
    cache: Cache<CacheKey, CachedEntry>,
    key_by_id: HashMap<RequestId, CacheKey>,
    max_bytes: u64,
) -> FrameStream {
    struct RecState {
        input: FrameStream,
        cache: Cache<CacheKey, CachedEntry>,
        key_by_id: HashMap<RequestId, CacheKey>,
        max_bytes: u64,
        buf: BytesMut,
        too_large: bool,
        errored: bool,
    }

    let state = RecState {
        input,
        cache,
        key_by_id,
        max_bytes,
        buf: BytesMut::new(),
        too_large: false,
        errored: false,
    };

    Box::pin(futures_util::stream::unfold(state, |mut st| async move {
        let item = st.input.next().await?;
        if let Ok(ref frame) = item {
            match frame {
                ResponseFrame::Header { chunk, .. } => {
                    st.buf.clear();
                    st.errored = false;
                    st.too_large = (chunk.len() as u64) > st.max_bytes;
                    if !st.too_large {
                        st.buf.extend_from_slice(chunk);
                    }
                }
                ResponseFrame::Body { chunk } => {
                    if !st.too_large && !st.errored {
                        if (st.buf.len() + chunk.len()) as u64 > st.max_bytes {
                            st.too_large = true;
                            st.buf.clear();
                        } else {
                            st.buf.extend_from_slice(chunk);
                        }
                    }
                }
                ResponseFrame::BodyEnd {
                    chunk,
                    id,
                    metadata,
                } => {
                    if !st.too_large && !st.errored {
                        if (st.buf.len() + chunk.len()) as u64 <= st.max_bytes {
                            st.buf.extend_from_slice(chunk);
                            if let Some(ctx) = id {
                                if let Some(key) = st.key_by_id.get(&ctx.value).cloned() {
                                    let bytes = st.buf.split().freeze();
                                    if ctx.to <= bytes.len() {
                                        let entry = CachedEntry {
                                            bytes,
                                            id_bounds: (ctx.from, ctx.to),
                                            metadata: metadata.clone(),
                                        };
                                        st.cache.insert(key, entry).await;
                                    }
                                }
                            }
                        }
                    }
                    st.buf.clear();
                    st.too_large = false;
                    st.errored = false;
                }
                ResponseFrame::ErrorHeader { .. }
                | ResponseFrame::ErrorBody { .. }
                | ResponseFrame::ErrorBodyEnd { .. } => {
                    st.buf.clear();
                    st.errored = true;
                }
            }
        }
        Some((item, st))
    }))
}

// ---------------------------------------------------------------------------
// Coalesce (Zero-copy singleflight deduplication with live ID-spliced fan-out)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FlightKey {
    method: compact_str::CompactString,
    params: Option<String>,
    metadata: BTreeMap<String, String>,
}

enum FollowerMsg {
    Frame(ResponseFrame),
    Fallback,
    Aborted,
}

struct Follower {
    id: RequestId,
    tx: mpsc::Sender<FollowerMsg>,
}

enum FlightState {
    Open(Vec<Follower>),
    Streaming(Vec<Follower>),
    Closed,
}

struct Flight {
    state: Mutex<FlightState>,
}

impl Flight {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(FlightState::Open(Vec::new())),
        })
    }

    fn try_join(&self, id: RequestId) -> Option<mpsc::Receiver<FollowerMsg>> {
        let mut guard = self.state.lock().unwrap();
        match &mut *guard {
            FlightState::Open(followers) => {
                let (tx, rx) = mpsc::channel(64);
                followers.push(Follower { id, tx });
                Some(rx)
            }
            _ => None,
        }
    }

    fn start_streaming(&self) -> Vec<Follower> {
        let mut guard = self.state.lock().unwrap();
        match std::mem::replace(&mut *guard, FlightState::Closed) {
            FlightState::Open(fs) if fs.is_empty() => Vec::new(),
            FlightState::Open(fs) => {
                let cloned_refs: Vec<Follower> = fs
                    .iter()
                    .map(|f| Follower {
                        id: f.id.clone(),
                        tx: f.tx.clone(),
                    })
                    .collect();
                *guard = FlightState::Streaming(fs);
                cloned_refs
            }
            other => {
                *guard = other;
                Vec::new()
            }
        }
    }

    fn release(&self) {
        let prev = {
            let mut guard = self.state.lock().unwrap();
            std::mem::replace(&mut *guard, FlightState::Closed)
        };
        match prev {
            FlightState::Open(fs) => {
                for f in fs {
                    let _ = f.tx.try_send(FollowerMsg::Fallback);
                }
            }
            FlightState::Streaming(fs) => {
                for f in fs {
                    let _ = f.tx.try_send(FollowerMsg::Aborted);
                }
            }
            FlightState::Closed => {}
        }
    }

    fn close_clean(&self) {
        let mut guard = self.state.lock().unwrap();
        *guard = FlightState::Closed;
    }
}

/// Drop guard that ensures followers are woken with `Fallback`/`Aborted` if a leader is cancelled.
struct LeaderGuard {
    in_flight: Arc<DashMap<FlightKey, Arc<Flight>>>,
    key: FlightKey,
    flight: Arc<Flight>,
}

impl Drop for LeaderGuard {
    fn drop(&mut self) {
        self.in_flight
            .remove_if(&self.key, |_, v| Arc::ptr_eq(v, &self.flight));
        self.flight.release();
    }
}

pub struct CoalesceRemote {
    pub inner: Arc<Remote>,
    in_flight: Arc<DashMap<FlightKey, Arc<Flight>>>,
}

impl CoalesceRemote {
    pub fn new(inner: Arc<Remote>) -> Self {
        Self {
            inner,
            in_flight: Arc::new(DashMap::new()),
        }
    }

    fn call(&self, req: RpcRequest) -> FrameStream {
        if req.body.shape != Shape::Single {
            return self.inner.call(req);
        }

        let wr = &req.body.values[0];
        let key = FlightKey {
            method: wr.method.clone(),
            params: wr.params_str().map(ToOwned::to_owned),
            metadata: req.metadata.clone(),
        };

        // Atomically register as leader or join existing open flight.
        let role = match self.in_flight.entry(key.clone()) {
            dashmap::mapref::entry::Entry::Vacant(slot) => {
                let flight = Flight::new();
                slot.insert(Arc::clone(&flight));
                Role::Leader(flight)
            }
            dashmap::mapref::entry::Entry::Occupied(slot) => {
                match slot.get().try_join(wr.id.clone()) {
                    Some(rx) => Role::Follower(rx),
                    None => Role::Bypass,
                }
            }
        };

        match role {
            Role::Bypass => self.inner.call(req),
            Role::Follower(rx) => follow_channel(rx, Arc::clone(&self.inner), req),
            Role::Leader(flight) => {
                let guard = LeaderGuard {
                    in_flight: Arc::clone(&self.in_flight),
                    key: key.clone(),
                    flight: Arc::clone(&flight),
                };
                let upstream = self.inner.call(req);
                intercept_leader(upstream, guard)
            }
        }
    }
}

enum Role {
    Leader(Arc<Flight>),
    Follower(mpsc::Receiver<FollowerMsg>),
    Bypass,
}

fn intercept_leader(upstream: FrameStream, guard: LeaderGuard) -> FrameStream {
    struct State {
        upstream: FrameStream,
        guard: LeaderGuard,
        started: bool,
        followers: Vec<(Follower, Option<IdContext>)>,
        header_id_spliced: bool,
        offset: usize,
    }

    let st = State {
        upstream,
        guard,
        started: false,
        followers: Vec::new(),
        header_id_spliced: false,
        offset: 0,
    };

    Box::pin(futures_util::stream::unfold(st, |mut st| async move {
        let item = st.upstream.next().await?;
        if !st.started {
            st.started = true;
            st.guard
                .in_flight
                .remove_if(&st.guard.key, |_, v| Arc::ptr_eq(v, &st.guard.flight));
            let fs = st.guard.flight.start_streaming();
            st.followers = fs.into_iter().map(|f| (f, None)).collect();
        }

        if st.followers.is_empty() {
            return Some((item, st));
        }

        match &item {
            Ok(ResponseFrame::Header {
                chunk,
                id: Some(ctx),
            }) if ctx.to <= chunk.len() => {
                for (f, f_ctx) in &mut st.followers {
                    let (patched, spliced) =
                        ResponseFrame::splice_id(chunk, ctx.from, ctx.to, &f.id);
                    *f_ctx = Some(spliced.clone());
                    let _ = f.tx.try_send(FollowerMsg::Frame(ResponseFrame::Header {
                        chunk: patched,
                        id: Some(spliced),
                    }));
                }
                st.header_id_spliced = true;
                st.offset = chunk.len();
            }
            Ok(ResponseFrame::Header { chunk, .. }) => {
                for (f, _) in &st.followers {
                    let _ = f.tx.try_send(FollowerMsg::Frame(ResponseFrame::Header {
                        chunk: chunk.clone(),
                        id: None,
                    }));
                }
                st.header_id_spliced = false;
                st.offset = chunk.len();
            }
            Ok(ResponseFrame::Body { chunk }) => {
                for (f, _) in &st.followers {
                    // Zero-copy `Bytes::clone` (atomic refcount bump only!).
                    let _ = f.tx.try_send(FollowerMsg::Frame(ResponseFrame::Body {
                        chunk: chunk.clone(),
                    }));
                }
                st.offset += chunk.len();
            }
            Ok(ResponseFrame::BodyEnd {
                chunk,
                id,
                metadata,
            }) => {
                if st.header_id_spliced {
                    for (f, f_ctx) in st.followers.drain(..) {
                        let _ = f.tx.try_send(FollowerMsg::Frame(ResponseFrame::BodyEnd {
                            chunk: chunk.clone(),
                            id: f_ctx,
                            metadata: metadata.clone(),
                        }));
                    }
                } else if let Some(ctx) = id {
                    if let (Some(local_from), Some(local_to)) =
                        (ctx.from.checked_sub(st.offset), ctx.to.checked_sub(st.offset))
                    {
                        if local_to <= chunk.len() {
                            for (f, _) in st.followers.drain(..) {
                                let (patched, local_ctx) =
                                    ResponseFrame::splice_id(chunk, local_from, local_to, &f.id);
                                let full_ctx = IdContext {
                                    value: f.id,
                                    from: ctx.from,
                                    to: ctx.from + (local_ctx.to - local_ctx.from),
                                };
                                let _ = f.tx.try_send(FollowerMsg::Frame(ResponseFrame::BodyEnd {
                                    chunk: patched,
                                    id: Some(full_ctx),
                                    metadata: metadata.clone(),
                                }));
                            }
                        } else {
                            for (f, _) in st.followers.drain(..) {
                                let _ = f.tx.try_send(FollowerMsg::Aborted);
                            }
                        }
                    } else {
                        for (f, _) in st.followers.drain(..) {
                            let _ = f.tx.try_send(FollowerMsg::Aborted);
                        }
                    }
                } else {
                    for (f, _) in st.followers.drain(..) {
                        let _ = f.tx.try_send(FollowerMsg::Aborted);
                    }
                }
                st.guard.flight.close_clean();
            }
            _ => {
                let msg_kind = st.offset == 0;
                for (f, _) in st.followers.drain(..) {
                    let _ = f.tx.try_send(if msg_kind {
                        FollowerMsg::Fallback
                    } else {
                        FollowerMsg::Aborted
                    });
                }
                st.guard.flight.close_clean();
            }
        }

        Some((item, st))
    }))
}

fn follow_channel(
    rx: mpsc::Receiver<FollowerMsg>,
    inner: Arc<Remote>,
    req: RpcRequest,
) -> FrameStream {
    enum State {
        Receiving {
            rx: mpsc::Receiver<FollowerMsg>,
            inner: Arc<Remote>,
            req: Option<RpcRequest>,
            received_any: bool,
        },
        Fallback(FrameStream),
        Done,
    }

    Box::pin(futures_util::stream::unfold(
        State::Receiving {
            rx,
            inner,
            req: Some(req),
            received_any: false,
        },
        |state| async move {
            match state {
                State::Done => None,
                State::Fallback(mut fb) => fb.next().await.map(|item| (item, State::Fallback(fb))),
                State::Receiving {
                    mut rx,
                    inner,
                    mut req,
                    received_any,
                } => match rx.recv().await {
                    Some(FollowerMsg::Frame(frame)) => {
                        let is_end = matches!(frame, ResponseFrame::BodyEnd { .. });
                        let next = if is_end {
                            State::Done
                        } else {
                            State::Receiving {
                                rx,
                                inner,
                                req,
                                received_any: true,
                            }
                        };
                        Some((Ok(frame), next))
                    }
                    Some(FollowerMsg::Fallback) => {
                        let mut fb = inner.call(req.take().unwrap());
                        fb.next().await.map(|item| (item, State::Fallback(fb)))
                    }
                    Some(FollowerMsg::Aborted) => Some((
                        Err(ProxyError::Stream("coalesced leader stream aborted".into())),
                        State::Done,
                    )),
                    None => {
                        if received_any {
                            Some((
                                Err(ProxyError::Stream(
                                    "coalesced leader stream ended unexpectedly".into(),
                                )),
                                State::Done,
                            ))
                        } else {
                            let mut fb = inner.call(req.take().unwrap());
                            fb.next().await.map(|item| (item, State::Fallback(fb)))
                        }
                    }
                },
            }
        },
    ))
}
