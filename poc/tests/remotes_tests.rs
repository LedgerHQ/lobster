// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

//! Imported from:
//! - `lobster.remotes.SwitchOnJrpcMethodTest`
//! - `lobster.remotes.MethodFilterTest`
//! - `lobster.remotes.LoadBalancerTest`
//! - `lobster.remotes.CachedTest`
//! - `lobster.remotes.CoalesceTest`
//! - `lobster.remotes.BackpressureTest`

use bytes::Bytes;
use futures_util::StreamExt;
use lobster_rs::desc::{MethodFilterMode, SwitchHealthMode};
use lobster_rs::model::{
    ErrorSource, JrpcError, RequestBody, RequestId, ResponseFrame, RpcRequest, WireRequest,
};
use lobster_rs::remote::{
    BackpressureRemote, CachedRemote, Check, CoalesceRemote, LoadBalancerRemote, MethodFilterRemote,
    Remote, SwitchRemote, TokenBucket,
};
use lobster_rs::streams::{decode, encode, ByteStream, FrameStream};
use serde_json::value::RawValue;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

fn mock_remote(result_val: i64, healthy: bool) -> Arc<Remote> {
    let check = if healthy { Check::Always } else { Check::Never };
    Arc::new(Remote::Custom {
        handler: Arc::new(move |req: RpcRequest| {
            let payload: String = req
                .body
                .values
                .iter()
                .map(|wr| {
                    let id_json = serde_json::to_string(&wr.id).unwrap();
                    format!(r#"{{"jsonrpc":"2.0","id":{id_json},"result":{result_val}}}"#)
                })
                .collect::<Vec<_>>()
                .join("");
            let input: ByteStream = Box::pin(futures_util::stream::once(async move {
                Ok(Bytes::from(payload))
            }));
            decode(input)
        }),
        check,
    })
}

fn single_req(id: i64, method: &str) -> RpcRequest {
    RpcRequest::new(RequestBody::single(WireRequest::new(
        RequestId::Num(id),
        method,
        None,
    )))
}

async fn collect_json(remote: &Remote, req: RpcRequest) -> serde_json::Value {
    let shape = req.body.shape;
    let bytes: Vec<u8> = encode(shape, remote.call(req))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flat_map(|r| r.unwrap().to_vec())
        .collect();
    serde_json::from_slice(&bytes).unwrap()
}

async fn collect_frames(remote: &Remote, req: RpcRequest) -> Vec<ResponseFrame> {
    remote
        .call(req)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(Result::unwrap)
        .collect()
}

// ── Switch tests ────────────────────────────────────────────────────────────

#[tokio::test]
async fn switch_exact_routes_single_and_heterogeneous_batch() {
    let r1 = mock_remote(1, true);
    let r2 = mock_remote(2, true);
    let r42 = mock_remote(42, true);
    let sw = Remote::Switch(SwitchRemote::exact(
        vec![("method1".into(), r1), ("method2".into(), r2)],
        r42,
        SwitchHealthMode::AlwaysEnabled,
    ));

    assert_eq!(collect_json(&sw, single_req(1, "method1")).await["result"], 1);
    assert_eq!(collect_json(&sw, single_req(1, "method2")).await["result"], 2);
    assert_eq!(collect_json(&sw, single_req(1, "method3")).await["result"], 42);

    let batch = RpcRequest::new(RequestBody::multiple(vec![
        WireRequest::new(RequestId::Num(1), "method1", None),
        WireRequest::new(RequestId::Num(2), "method2", None),
    ]));
    let arr = collect_json(&sw, batch).await;
    let items: HashSet<(i64, i64)> = arr
        .as_array()
        .unwrap()
        .iter()
        .map(|v| (v["id"].as_i64().unwrap(), v["result"].as_i64().unwrap()))
        .collect();
    assert_eq!(items, HashSet::from([(1, 1), (2, 2)]));
}

#[tokio::test]
async fn switch_regexp_routes_patterns_and_capturing_groups() {
    let r1 = mock_remote(1, true);
    let r2 = mock_remote(2, true);
    let r42 = mock_remote(42, true);
    let sw = Remote::Switch(
        SwitchRemote::regexp(
            vec![
                ("eth_(getBalance|getCode)".into(), r1),
                ("net_(version|listening)".into(), r2),
            ],
            r42,
            SwitchHealthMode::AlwaysEnabled,
        )
        .unwrap(),
    );

    assert_eq!(collect_json(&sw, single_req(1, "eth_getBalance")).await["result"], 1);
    assert_eq!(collect_json(&sw, single_req(1, "net_version")).await["result"], 2);
    assert_eq!(collect_json(&sw, single_req(1, "debug_trace")).await["result"], 42);
}

// ── MethodFilter tests ──────────────────────────────────────────────────────

#[tokio::test]
async fn method_filter_deny_and_allow_modes() {
    let received = Arc::new(Mutex::new(Vec::<String>::new()));
    let rec_clone = Arc::clone(&received);
    let inner = Arc::new(Remote::Custom {
        handler: Arc::new(move |req: RpcRequest| {
            {
                let mut guard = rec_clone.lock().unwrap();
                for wr in &req.body.values {
                    guard.push(wr.method.to_string());
                }
            }
            mock_remote(1, true).call(req)
        }),
        check: Check::Always,
    });

    let deny = Remote::MethodFilter(
        MethodFilterRemote::new(
            Arc::clone(&inner),
            MethodFilterMode::Deny,
            vec!["debug_.*".into(), "admin_.*".into()],
        )
        .unwrap(),
    );
    let batch = RpcRequest::new(RequestBody::multiple(vec![
        WireRequest::new(RequestId::Num(1), "eth_call", None),
        WireRequest::new(RequestId::Num(2), "debug_traceCall", None),
        WireRequest::new(RequestId::Num(3), "admin_peers", None),
    ]));
    let frames = collect_frames(&deny, batch).await;
    // Refusals come before node answers.
    assert!(frames[0].is_error());
    let refused_ids: Vec<RequestId> = frames
        .iter()
        .filter_map(|f| match f {
            ResponseFrame::ErrorBodyEnd {
                id: Some(ctx),
                error,
                ..
            } if error.source == ErrorSource::Policy
                && error.code == Some(JrpcError::METHOD_NOT_FOUND) =>
            {
                Some(ctx.value.clone())
            }
            _ => None,
        })
        .collect();
    assert_eq!(refused_ids, vec![RequestId::Num(2), RequestId::Num(3)]);
    assert_eq!(*received.lock().unwrap(), vec!["eth_call".to_owned()]);

    // Allow mode with exact full-name matching
    received.lock().unwrap().clear();
    let allow = Remote::MethodFilter(
        MethodFilterRemote::new(inner, MethodFilterMode::Allow, vec!["eth_call".into()]).unwrap(),
    );
    let batch2 = RpcRequest::new(RequestBody::multiple(vec![
        WireRequest::new(RequestId::Num(1), "eth_call", None),
        WireRequest::new(RequestId::Num(2), "eth_callMany", None),
        WireRequest::new(RequestId::Num(3), "xeth_call", None),
    ]));
    let _ = collect_frames(&allow, batch2).await;
    assert_eq!(*received.lock().unwrap(), vec!["eth_call".to_owned()]);
}

// ── LoadBalancer tests ──────────────────────────────────────────────────────

#[tokio::test]
async fn load_balancer_weighted_distribution_and_unhealthy_skip() {
    let r1 = mock_remote(1, true);
    let r2 = mock_remote(2, true);
    let r3 = mock_remote(3, true);
    let lb = Remote::LoadBalancer(LoadBalancerRemote::new(vec![(r1, 1), (r2, 2), (r3, 3)]));

    let mut counts: HashMap<i64, usize> = HashMap::new();
    for _ in 0..60 {
        let v = collect_json(&lb, single_req(1, "eth_blockNumber")).await;
        *counts.entry(v["result"].as_i64().unwrap()).or_default() += 1;
    }
    assert_eq!(counts.get(&1), Some(&10));
    assert_eq!(counts.get(&2), Some(&20));
    assert_eq!(counts.get(&3), Some(&30));

    // Unhealthy remote is skipped
    let healthy1 = mock_remote(1, true);
    let unhealthy2 = mock_remote(2, false);
    let healthy3 = mock_remote(3, true);
    let lb2 = Remote::LoadBalancer(LoadBalancerRemote::new(vec![
        (healthy1, 1),
        (unhealthy2, 2),
        (healthy3, 3),
    ]));
    let mut counts2: HashMap<i64, usize> = HashMap::new();
    for _ in 0..40 {
        let v = collect_json(&lb2, single_req(1, "eth_blockNumber")).await;
        *counts2.entry(v["result"].as_i64().unwrap()).or_default() += 1;
    }
    assert_eq!(counts2.get(&1), Some(&10));
    assert_eq!(counts2.get(&2), None);
    assert_eq!(counts2.get(&3), Some(&30));
}

// ── Cached tests ────────────────────────────────────────────────────────────

#[tokio::test]
async fn cache_serves_warm_hit_with_spliced_id_and_does_not_corrupt_inner_id() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);
    // Response puts `"result"` (which itself contains `"id":1`) BEFORE top-level `"id"` (Solana style).
    let inner = Arc::new(Remote::Custom {
        handler: Arc::new(move |req: RpcRequest| {
            calls_c.fetch_add(1, Ordering::SeqCst);
            let id = serde_json::to_string(&req.body.values[0].id).unwrap();
            let body = format!(r#"{{"jsonrpc":"2.0","result":{{"id":1,"val":"ok"}},"id":{id}}}"#);
            let input: ByteStream =
                Box::pin(futures_util::stream::once(async move { Ok(Bytes::from(body)) }));
            decode(input)
        }),
        check: Check::Always,
    });

    let cached = Remote::Cache(CachedRemote::new(inner, 64 * 1024, Duration::from_secs(60)));
    let r1 = collect_json(&cached, single_req(1, "eth_blockNumber")).await;
    let r2 = collect_json(&cached, single_req(99, "eth_blockNumber")).await;

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(r1["id"], 1);
    assert_eq!(r2["id"], 99);
    // Inner `result.id` must NOT be corrupted!
    assert_eq!(r2["result"]["id"], 1);
}

#[tokio::test]
async fn cache_batch_forwards_only_misses() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);
    let inner = Arc::new(Remote::Custom {
        handler: Arc::new(move |req: RpcRequest| {
            calls_c.fetch_add(req.body.values.len(), Ordering::SeqCst);
            let payload: String = req
                .body
                .values
                .iter()
                .map(|wr| {
                    let id = serde_json::to_string(&wr.id).unwrap();
                    format!(r#"{{"jsonrpc":"2.0","id":{id},"result":"{}"}}"#, wr.method)
                })
                .collect();
            let input: ByteStream = Box::pin(futures_util::stream::once(async move {
                Ok(Bytes::from(payload))
            }));
            decode(input)
        }),
        check: Check::Always,
    });

    let cached = Remote::Cache(CachedRemote::new(inner, 64 * 1024, Duration::from_secs(60)));

    let warm = RpcRequest::new(RequestBody::multiple(vec![
        WireRequest::new(RequestId::Num(1), "method_a", None),
        WireRequest::new(RequestId::Num(2), "method_b", None),
    ]));
    let _ = collect_json(&cached, warm).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let mixed = RpcRequest::new(RequestBody::multiple(vec![
        WireRequest::new(RequestId::Num(11), "method_a", None),
        WireRequest::new(RequestId::Num(12), "method_b", None),
        WireRequest::new(RequestId::Num(13), "method_c", None),
    ]));
    let res = collect_json(&cached, mixed).await;
    // Only `method_c` missed!
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let pairs: HashSet<(i64, String)> = res
        .as_array()
        .unwrap()
        .iter()
        .map(|v| {
            (
                v["id"].as_i64().unwrap(),
                v["result"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        pairs,
        HashSet::from([
            (11, "method_a".into()),
            (12, "method_b".into()),
            (13, "method_c".into()),
        ])
    );
}

// ── Coalesce tests ──────────────────────────────────────────────────────────

#[tokio::test]
async fn coalesce_deduplicates_concurrent_identical_requests_and_splices_ids() {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));

    let s = Arc::clone(&started);
    let r = Arc::clone(&release);
    let c = Arc::clone(&calls);

    let inner = Arc::new(Remote::Custom {
        handler: Arc::new(move |req: RpcRequest| {
            let s = Arc::clone(&s);
            let r = Arc::clone(&r);
            let c = Arc::clone(&c);
            let id = serde_json::to_string(&req.body.values[0].id).unwrap();
            let stream: ByteStream = Box::pin(futures_util::stream::once(async move {
                c.fetch_add(1, Ordering::SeqCst);
                s.notify_one();
                r.notified().await;
                Ok(Bytes::from(format!(
                    r#"{{"jsonrpc":"2.0","id":{id},"result":123}}"#
                )))
            }));
            decode(stream)
        }),
        check: Check::Always,
    });

    let coalesce = Arc::new(Remote::Coalesce(CoalesceRemote::new(inner)));

    let c1 = Arc::clone(&coalesce);
    let h1 = tokio::spawn(async move { collect_json(&c1, single_req(1, "getSlot")).await });
    started.notified().await;

    let c2 = Arc::clone(&coalesce);
    let h2 = tokio::spawn(async move { collect_json(&c2, single_req(2, "getSlot")).await });

    let c3 = Arc::clone(&coalesce);
    let h3 = tokio::spawn(async move {
        let req = RpcRequest::new(RequestBody::single(WireRequest::new(
            RequestId::Txt("req-3".into()),
            "getSlot",
            None,
        )));
        collect_json(&c3, req).await
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    release.notify_waiters();

    let (r1, r2, r3) = tokio::join!(h1, h2, h3);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(r1.unwrap(), serde_json::json!({"jsonrpc":"2.0","id":1,"result":123}));
    assert_eq!(r2.unwrap(), serde_json::json!({"jsonrpc":"2.0","id":2,"result":123}));
    assert_eq!(r3.unwrap(), serde_json::json!({"jsonrpc":"2.0","id":"req-3","result":123}));
}

#[tokio::test]
async fn coalesce_distinct_params_are_not_coalesced() {
    let calls = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&calls);
    let inner = Arc::new(Remote::Custom {
        handler: Arc::new(move |req: RpcRequest| {
            c.fetch_add(1, Ordering::SeqCst);
            let id = serde_json::to_string(&req.body.values[0].id).unwrap();
            let stream: ByteStream = Box::pin(futures_util::stream::once(async move {
                Ok(Bytes::from(format!(r#"{{"jsonrpc":"2.0","id":{id},"result":1}}"#)))
            }));
            decode(stream)
        }),
        check: Check::Always,
    });
    let coalesce = Remote::Coalesce(CoalesceRemote::new(inner));
    let req1 = RpcRequest::new(RequestBody::single(WireRequest::new(
        RequestId::Num(1),
        "getSlot",
        Some(RawValue::from_string("[1]".into()).unwrap()),
    )));
    let req2 = RpcRequest::new(RequestBody::single(WireRequest::new(
        RequestId::Num(2),
        "getSlot",
        Some(RawValue::from_string("[2]".into()).unwrap()),
    )));
    let _ = collect_json(&coalesce, req1).await;
    let _ = collect_json(&coalesce, req2).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

// ── Backpressure tests ──────────────────────────────────────────────────────

#[tokio::test]
async fn backpressure_debits_all_or_nothing_across_batches() {
    let bucket = TokenBucket::new(5, Duration::from_secs(3600));
    let bp = Remote::Backpressure(BackpressureRemote {
        inner: mock_remote(1, true),
        bucket,
    });

    let batch_of = |n: i64| {
        RpcRequest::new(RequestBody::multiple(
            (1..=n)
                .map(|i| WireRequest::new(RequestId::Num(i), "m", None))
                .collect(),
        ))
    };

    let r3a = collect_frames(&bp, batch_of(3)).await; // 5 -> 2
    let r3b = collect_frames(&bp, batch_of(3)).await; // needs 3, only 2 -> rejected
    let r2 = collect_frames(&bp, batch_of(2)).await; // 2 -> 0
    let r1 = collect_frames(&bp, batch_of(1)).await; // 0 -> rejected

    assert!(r3a.iter().all(|f| !f.is_error()));
    assert!(r3b.iter().all(ResponseFrame::is_error));
    assert!(r2.iter().all(|f| !f.is_error()));
    assert!(r1.iter().all(ResponseFrame::is_error));
}

#[tokio::test]
async fn fallback_switches_on_health_flag() {
    let primary_healthy = Arc::new(AtomicBool::new(true));
    let p_flag = Arc::clone(&primary_healthy);
    let primary = Arc::new(Remote::Custom {
        handler: Arc::new(|req| mock_remote(1, true).call(req)),
        check: Check::Flag(p_flag),
    });
    let fallback = mock_remote(2, true);
    let fb = Remote::Fallback(lobster_rs::remote::FallbackRemote { primary, fallback });

    assert_eq!(collect_json(&fb, single_req(1, "m")).await["result"], 1);
    primary_healthy.store(false, Ordering::Relaxed);
    assert_eq!(collect_json(&fb, single_req(1, "m")).await["result"], 2);
}

// Keep unused import clean
#[allow(dead_code)]
fn _assert_frame_stream(_: FrameStream) {}
