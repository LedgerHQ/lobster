// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

//! Isolated benchmark of the `lobster-rs` binary:
//! Spawns `target/release/lobster-rs` as a separate OS process so RSS and CPU reflect the
//! **proxy alone** (unpolluted by the mock nodes or the 500-client load generator).

use bytes::Bytes;
use http::header::CONTENT_TYPE;
use http::{Method, Request, Response, StatusCode, Uri};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use lobster_rs::remote::{build_http_client, HttpClient};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const FAST_NODE_PORT: u16 = 19383;
const SLOW_NODE_PORT: u16 = 19385;
const LOBSTER_PORT: u16 = 19384;

fn rpc(id: usize, method: &str) -> String {
    format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"{method}","params":[]}}"#)
}

async fn start_mock_node(
    addr: SocketAddr,
    delay: Duration,
    small: Bytes,
    large: Bytes,
    batch: Bytes,
) {
    let listener = TcpListener::bind(addr).await.unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let _ = stream.set_nodelay(true);
            let io = TokioIo::new(stream);
            let small = small.clone();
            let large = large.clone();
            let batch = batch.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let small = small.clone();
                    let large = large.clone();
                    let batch = batch.clone();
                    async move {
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                        let answer = if body.starts_with(b"[") {
                            batch
                        } else if body.windows(11).any(|w| w == b"eth_getLogs") {
                            large
                        } else {
                            small
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "application/json")
                                .body(Full::new(answer))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .keep_alive(true)
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });
}

async fn call_once(client: &HttpClient, uri: &Uri, body: &Bytes, min_resp_bytes: usize) -> Duration {
    let t0 = Instant::now();
    let req = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(body.clone()))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "non-200 from proxy on {uri}");
    let resp_bytes = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(
        resp_bytes.len() >= min_resp_bytes,
        "response too short ({} < {min_resp_bytes}) on {uri}",
        resp_bytes.len()
    );
    t0.elapsed()
}

async fn run_scenario(
    client: HttpClient,
    uri: Uri,
    clients: usize,
    calls: usize,
    body: Bytes,
    min_resp_bytes: usize,
) -> (Duration, Vec<Duration>) {
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(clients);
    for _ in 0..clients {
        let client = client.clone();
        let uri = uri.clone();
        let body = body.clone();
        handles.push(tokio::spawn(async move {
            let mut lats = Vec::with_capacity(calls);
            for _ in 0..calls {
                lats.push(call_once(&client, &uri, &body, min_resp_bytes).await);
            }
            lats
        }));
    }
    let mut all_lats = Vec::with_capacity(clients * calls);
    for h in handles {
        all_lats.extend(h.await.unwrap());
    }
    let total = t0.elapsed();
    all_lats.sort_unstable();
    (total, all_lats)
}

async fn measure(
    client: &HttpClient,
    uri: &Uri,
    clients: usize,
    calls: usize,
    body: Bytes,
    min_resp_bytes: usize,
) -> (Duration, Vec<Duration>) {
    let _ = run_scenario(
        client.clone(),
        uri.clone(),
        clients,
        calls,
        body.clone(),
        min_resp_bytes,
    )
    .await;
    let mut runs = Vec::with_capacity(3);
    for _ in 0..3 {
        runs.push(
            run_scenario(
                client.clone(),
                uri.clone(),
                clients,
                calls,
                body.clone(),
                min_resp_bytes,
            )
            .await,
        );
    }
    runs.sort_by_key(|(d, _)| *d);
    runs.swap_remove(1)
}

fn pct_us(lats: &[Duration], p: f64) -> u128 {
    let idx = ((lats.len() as f64) * p) as usize;
    lats[idx.min(lats.len() - 1)].as_micros()
}

/// Reads current RSS (MiB) and cumulative CPU seconds of the isolated proxy PID via `ps`.
fn sample_pid_stats(pid: u32) -> (f64, f64) {
    let out = Command::new("ps")
        .args(["-o", "rss=,time=", "-p", &pid.to_string()])
        .output()
        .expect("ps failed");
    let text = String::from_utf8_lossy(&out.stdout);
    let mut parts = text.split_whitespace();
    let rss_kib: f64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0.0);
    let time_str = parts.next().unwrap_or("0:00.00");
    let cpu_secs = parse_ps_time(time_str);
    (rss_kib / 1024.0, cpu_secs)
}

fn parse_ps_time(s: &str) -> f64 {
    let parts: Vec<&str> = s.split(':').collect();
    match parts.as_slice() {
        [m, sec] => m.parse::<f64>().unwrap_or(0.0) * 60.0 + sec.parse::<f64>().unwrap_or(0.0),
        [h, m, sec] => {
            h.parse::<f64>().unwrap_or(0.0) * 3600.0
                + m.parse::<f64>().unwrap_or(0.0) * 60.0
                + sec.parse::<f64>().unwrap_or(0.0)
        }
        _ => 0.0,
    }
}

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::main]
async fn main() {
    let small = Bytes::from_static(br#"{"jsonrpc":"2.0","id":1,"result":"0x1"}"#);
    let large = Bytes::from(format!(
        r#"{{"jsonrpc":"2.0","id":1,"result":"0x{}"}}"#,
        "ab".repeat(512 * 1024)
    ));
    let batch_str = format!(
        "[{}]",
        (1..=10)
            .map(|i| format!(r#"{{"jsonrpc":"2.0","id":{i},"result":"0x1"}}"#))
            .collect::<Vec<_>>()
            .join(",")
    );
    let batch = Bytes::from(batch_str);

    start_mock_node(
        format!("127.0.0.1:{FAST_NODE_PORT}").parse().unwrap(),
        Duration::ZERO,
        small.clone(),
        large.clone(),
        batch.clone(),
    )
    .await;

    start_mock_node(
        format!("127.0.0.1:{SLOW_NODE_PORT}").parse().unwrap(),
        Duration::from_millis(20),
        small,
        large,
        batch,
    )
    .await;

    // Write temporary TOML config for the isolated `lobster-rs` proxy process.
    let cfg_path = std::env::temp_dir().join("lobster-rs-bench.toml");
    let toml_cfg = format!(
        r#"
host = "127.0.0.1"
port = {LOBSTER_PORT}

[remote.backends.fast]
type = "HttpEndpoint"
name = "fast"
uri = "http://127.0.0.1:{FAST_NODE_PORT}"

[remote.backends.slow]
type = "HttpEndpoint"
name = "slow"
uri = "http://127.0.0.1:{SLOW_NODE_PORT}"

[remote.frontends."/"]
httpPath = "/"
remote = "fast"

[remote.frontends."/slow"]
httpPath = "/slow"
remote = "slow"
"#
    );
    std::fs::write(&cfg_path, toml_cfg).unwrap();

    // Locate `lobster-rs` binary next to `bench` (same target/release/ directory).
    let proxy_bin = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .join("lobster-rs");
    let proxy = ChildGuard(
        Command::new(&proxy_bin)
            .arg(&cfg_path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("failed to spawn {}: {e}", proxy_bin.display())),
    );
    let proxy_pid = proxy.0.id();

    // Wait until isolated proxy accepts TCP connections (handles macOS cold-start code signing).
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(("127.0.0.1", LOBSTER_PORT))
            .await
            .is_ok()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (idle_rss, _) = sample_pid_stats(proxy_pid);

    let client = build_http_client();
    let call_body = Bytes::from(rpc(1, "eth_blockNumber"));
    let large_body = Bytes::from(rpc(1, "eth_getLogs"));
    let batch_body = Bytes::from(format!(
        "[{}]",
        (1..=10)
            .map(|i| rpc(i, "eth_blockNumber"))
            .collect::<Vec<_>>()
            .join(",")
    ));

    let fast_uri: Uri = format!("http://127.0.0.1:{LOBSTER_PORT}/").parse().unwrap();
    let (c_dur, c_lats) = measure(&client, &fast_uri, 50, 1000, call_body.clone(), 30).await;
    let (l_dur, _) = measure(&client, &fast_uri, 10, 50, large_body.clone(), 1_000_000).await;
    let (b_dur, b_lats) = measure(&client, &fast_uri, 20, 200, batch_body.clone(), 300).await;
    let (after_fast_rss, _) = sample_pid_stats(proxy_pid);

    println!("\nISOLATED PROXY BENCHMARK (simd-json-scanner + SmallVec/CompactString)");
    println!("  proxy idle RSS : {idle_rss:.1} MiB");
    println!(
        "  calls (50x1000): {:.0} req/s, p50 {} µs, p99 {} µs",
        50_000.0 / c_dur.as_secs_f64(),
        pct_us(&c_lats, 0.5),
        pct_us(&c_lats, 0.99),
    );
    println!(
        "  1 MiB (10x50)  : {:.1} MiB/s ({} ms)",
        500.0 / l_dur.as_secs_f64(),
        l_dur.as_millis(),
    );
    println!(
        "  batch10 (20x200): {:.0} batch/s, p50 {} µs, p99 {} µs",
        4_000.0 / b_dur.as_secs_f64(),
        pct_us(&b_lats, 0.5),
        pct_us(&b_lats, 0.99),
    );
    println!("  proxy RSS after 0ms load: {after_fast_rss:.1} MiB");

    let slow_uri: Uri = format!("http://127.0.0.1:{LOBSTER_PORT}/slow").parse().unwrap();
    let (_, cpu0) = sample_pid_stats(proxy_pid);
    let (dur, lats) = run_scenario(client, slow_uri, 500, 40, call_body, 30).await;
    let (slow_rss, cpu1) = sample_pid_stats(proxy_pid);
    let total_calls = 500 * 40;
    let proxy_cpu_us = ((cpu1 - cpu0) * 1_000_000.0) / total_calls as f64;

    println!("\nISOLATED PROXY — 20ms slow node, 500 concurrent clients (500x40)");
    println!(
        "  throughput     : {:.0} req/s, p50 {:.2} ms, p99 {:.2} ms (node=20.0ms)",
        total_calls as f64 / dur.as_secs_f64(),
        pct_us(&lats, 0.5) as f64 / 1000.0,
        pct_us(&lats, 0.99) as f64 / 1000.0,
    );
    println!(
        "  PROXY ONLY     : CPU {:.1} µs/req, RSS {:.1} MiB (idle: {:.1} MiB)",
        proxy_cpu_us, slow_rss, idle_rss,
    );
}
