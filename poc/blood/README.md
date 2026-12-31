# Lobster in Blood: local performance study

This experiment compares three HTTP proxies on one machine. It uses the Scala application, the [Rust prototype](https://github.com/LedgerHQ/lobster/pull/454) and a smaller Blood prototype. All traffic stays on `127.0.0.1`.

## Linux sandbox: original k6 workload

The [sandbox run](sandbox.md) uses the saturation workload from the [Rust study](https://github.com/LedgerHQ/lobster/pull/454). All three proxies use one direct endpoint and the same mock node. The Rust repository contains a separate `bench.rs` program. The published saturation table used `bench.js` on the sandbox.

Blood waits for a complete upstream reply in the request handler. Other clients can wait in a queue. The same number of k6 clients does not guarantee the same number of simultaneous upstream responses. RSS alone cannot establish the memory cost of buffering versus streaming.

## macOS: separate comparison with a method switch

On an Apple M1 Max, Blood had the lowest RSS **after** each workload. The Go harness waits for all clients to finish before it reads RSS. These samples miss temporary allocations under load. Rust handled the most requests per second in three scenarios. Blood handled the most requests per second for 1 MiB results.

Each column shows the median of three runs. [All 36 measurements](results.md) include the request counts and durations.

| Scenario | Proxy | HTTP req/s | p50 (ms) | p99 (ms) | CPU (µs/req) | End RSS (MiB) |
|---|---|---:|---:|---:|---:|---:|
| small | Scala | 17,206.6 | 0.800 | 3.138 | 360.95 | 585.5 |
| small | Rust | 44,184.0 | 0.332 | 0.917 | 57.97 | 13.0 |
| small | Blood | 14,712.1 | 0.988 | 2.443 | 30.44 | 5.4 |
| medium | Scala | 7,685.0 | 1.794 | 6.663 | 760.20 | 589.5 |
| medium | Rust | 16,364.5 | 0.905 | 2.180 | 186.26 | 17.7 |
| medium | Blood | 10,209.3 | 1.450 | 3.156 | 55.62 | 7.2 |
| large | Scala | 291.6 | 52.760 | 111.467 | 18,758.43 | 630.3 |
| large | Rust | 652.5 | 24.646 | 33.797 | 6,021.41 | 19.5 |
| large | Blood | 887.2 | 16.853 | 35.744 | 968.32 | 12.7 |
| batch10 | Scala | 12,957.5 | 1.138 | 2.864 | 474.65 | 645.7 |
| batch10 | Rust | 38,843.3 | 0.366 | 1.110 | 65.48 | 20.5 |
| batch10 | Blood | 12,737.1 | 1.155 | 2.568 | 34.06 | 12.7 |

## Proxy behavior

At startup, [config.blood](src/config.blood) resolves named TOML references into a graph. It rejects cycles and missing references. Frontends select a root by HTTP path. Each switch selects a child by exact JSON-RPC method. A weighted round robin balancer assigns consecutive calls in proportion to each weight.

[rpc.blood](src/rpc.blood) validates the complete request before dispatch. When all calls use one endpoint, the proxy sends the original body once. Otherwise, the proxy sends each permitted call in order and combines the replies. `Deny` returns `-32601` with the original ID. A failure after partial dispatch can leave completed calls upstream. The proxy never retries them.

The prototype accepts only HTTP POST requests with IDs. It buffers replies up to 8 MiB. The HTTP handler waits for each upstream exchange. A slow endpoint can delay other clients. The direct path passes upstream bodies through without JSON-RPC response validation.

The prototype supports a subset of the Lobster configuration. It ignores extra options. It has no TLS, WebSockets, cache, coalescing, health checks, failover or telemetry. Use only the local test configurations in [bench.go](bench.go) and [lobster-direct.toml](k6/lobster-direct.toml).

## Reproduce the macOS comparison

Use macOS, Blood 0.0.26, Clang, Go 1.25 or later, Java 21, sbt and a Rust toolchain with edition 2024 support. Start at the repository root.

1. Build Scala and the Rust revision from the study.

```sh
sbt -J-Xmx2g assembly
git fetch origin pull/454/head
git worktree add --detach ../lobster-rust-study 8c8b97adb0c8dad299846cd7981b533bd160a58a
cargo build --manifest-path ../lobster-rust-study/poc/Cargo.toml --release --locked --bin lobster-rs
```

2. Build Blood and run the checks.

```sh
cd poc/blood
blood pkg fetch
blood --frozen check
blood lint
blood test --engine native
blood --frozen build --release -o ./lobster-blood
go vet bench.go bench_test.go
go test bench.go bench_test.go
```

3. Run one proxy at a time. Each command prints CSV to standard output.

```sh
go run bench.go -- java -Xms512m -Xmx512m -jar ../../target/lobster-uber.jar
go run bench.go -- ../../../lobster-rust-study/poc/target/release/lobster-rs
go run bench.go -- ./lobster-blood
```

## What the benchmark measures

The Go harness starts two mock nodes and a separate proxy process. Each proxy reads the same TOML topology with fresh local ports. The archive node accepts only `eth_getLogs`. The other node accepts `eth_blockNumber` and `eth_call`. A mixed batch checks both routes before measurement.

| Scenario | Request | Result per call |
|---|---|---|
| small | `eth_blockNumber` | `0x1` |
| medium | `eth_call` | 24 KiB string |
| large | `eth_getLogs` | 1 MiB string |
| batch10 | 10 × `eth_blockNumber` | `0x1` |

Each of 16 clients waits for a complete reply before the next request. Each scenario starts with 5 seconds of warmup. Three runs of 5 seconds follow. The flags `-clients`, `-warmup`, `-runs` and `-duration` precede `--`.

Latency includes the HTTP round trip and response checks. The harness checks the status, IDs and results. It compares each response with a validated sample. If the bytes differ, it checks the JSON again to allow a different batch order. An error invalidates the run.

Throughput counts HTTP requests per second. For `batch10`, multiply throughput by ten to obtain calls per second. The harness reads `ps` for the proxy PID before and after each run. CPU time per request excludes the mocks and clients. RSS is a sample at the end of each run. It can reflect earlier scenarios in the same process.

The proxies differ in feature coverage, concurrency and response handling. These measurements describe the implementations on loopback. They cannot predict production performance or isolate the cost of a language.
