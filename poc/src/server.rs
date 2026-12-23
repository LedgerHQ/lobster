// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

//! Hyper 1.x HTTP proxy server with precomputed path dispatch and unified `ResponseFrame` streaming.

use crate::interpreter::CompiledTopology;
use crate::model::{RequestBody, ResponseFrame, RpcRequest, Shape};
use crate::streams::{wire_bytes, FrameStream};
use bytes::Bytes;
use futures_core::Stream;
use http::header::CONTENT_TYPE;
use http::{Request, Response, StatusCode};
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::net::TcpListener;

/// Direct `hyper::body::Body` over `FrameStream` with frame coalescing.
pub enum ProxyBody {
    Empty,
    Framed {
        frames: FrameStream,
        shape: Shape,
        opened: bool,
        pending_comma: bool,
        queued: Option<Bytes>,
        finished: bool,
    },
}

impl Body for ProxyBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.as_mut().get_mut() {
            ProxyBody::Empty => Poll::Ready(None),
            ProxyBody::Framed {
                frames,
                shape,
                opened,
                pending_comma,
                queued,
                finished,
            } => {
                if let Some(b) = queued.take() {
                    return Poll::Ready(Some(Ok(Frame::data(b))));
                }
                if *finished {
                    return Poll::Ready(None);
                }

                // 100% zero-copy streaming: emit each `Bytes` frame directly without copying;
                // `hyper` uses `writev(true)` to coalesce slices in the kernel.
                loop {
                    match Pin::new(&mut *frames).poll_next(cx) {
                        Poll::Ready(Some(Ok(frame))) => {
                            let is_end = matches!(
                                frame,
                                ResponseFrame::BodyEnd { .. } | ResponseFrame::ErrorBodyEnd { .. }
                            );
                            let b = wire_bytes(&frame);

                            match shape {
                                Shape::Single => {
                                    if !b.is_empty() {
                                        return Poll::Ready(Some(Ok(Frame::data(b))));
                                    }
                                }
                                Shape::Multiple => {
                                    if !*opened {
                                        *opened = true;
                                        *pending_comma = is_end;
                                        if !b.is_empty() {
                                            *queued = Some(b);
                                        }
                                        return Poll::Ready(Some(Ok(Frame::data(
                                            Bytes::from_static(b"["),
                                        ))));
                                    } else if *pending_comma {
                                        *pending_comma = is_end;
                                        if !b.is_empty() {
                                            *queued = Some(b);
                                        }
                                        return Poll::Ready(Some(Ok(Frame::data(
                                            Bytes::from_static(b","),
                                        ))));
                                    } else {
                                        *pending_comma = is_end;
                                        if !b.is_empty() {
                                            return Poll::Ready(Some(Ok(Frame::data(b))));
                                        }
                                    }
                                }
                            }
                        }
                        Poll::Ready(Some(Err(_))) => {
                            *finished = true;
                            return Poll::Ready(None);
                        }
                        Poll::Ready(None) => {
                            *finished = true;
                            if *shape == Shape::Multiple {
                                let tail = if *opened {
                                    Bytes::from_static(b"]")
                                } else {
                                    Bytes::from_static(b"[]")
                                };
                                return Poll::Ready(Some(Ok(Frame::data(tail))));
                            }
                            return Poll::Ready(None);
                        }
                        Poll::Pending => return Poll::Pending,
                    }
                }
            }
        }
    }
}

fn empty_response(status: StatusCode) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .body(ProxyBody::Empty)
        .unwrap()
}

fn parse_query_params(query: Option<&str>) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    if let Some(q) = query {
        for pair in q.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                map.insert(k.to_owned(), v.to_owned());
            } else if !pair.is_empty() {
                map.insert(pair.to_owned(), String::new());
            }
        }
    }
    map
}

pub async fn handle_request(
    req: Request<Incoming>,
    topology: Arc<CompiledTopology>,
    max_batch_size: usize,
) -> Result<Response<ProxyBody>, Infallible> {
    let Some(frontend) = topology.find_http(req.uri().path()) else {
        return Ok(empty_response(StatusCode::NOT_FOUND));
    };

    let metadata = parse_query_params(req.uri().query());
    let collected = match req.into_body().collect().await {
        Ok(c) => c.to_bytes(),
        Err(_) => return Ok(empty_response(StatusCode::BAD_REQUEST)),
    };

    let body = match RequestBody::parse_owned(collected) {
        Ok(b) => b,
        Err(_) => return Ok(empty_response(StatusCode::BAD_REQUEST)),
    };

    if body.values.len() > max_batch_size {
        return Ok(empty_response(StatusCode::PAYLOAD_TOO_LARGE));
    }

    let shape = body.shape;
    let rpc_req = RpcRequest::with_metadata(body, metadata);
    let frames = frontend.remote.call(rpc_req);

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/json")
        .body(ProxyBody::Framed {
            frames,
            shape,
            opened: false,
            pending_comma: false,
            queued: None,
            finished: false,
        })
        .unwrap())
}

pub async fn serve(
    addr: SocketAddr,
    topology: Arc<CompiledTopology>,
    max_batch_size: usize,
) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let io = TokioIo::new(stream);
        let topo = Arc::clone(&topology);
        tokio::spawn(async move {
            let service = service_fn(move |req| {
                handle_request(req, Arc::clone(&topo), max_batch_size)
            });
            let _ = http1::Builder::new()
                .keep_alive(true)
                .writev(true)
                .pipeline_flush(true)
                .max_buf_size(32 * 1024)
                .serve_connection(io, service)
                .await;
        });
    }
}
