# Lobster in Blood: performance study

This experiment compares the Scala application, the [Rust prototype](https://github.com/LedgerHQ/lobster/pull/454) and a smaller Blood prototype. By default, all traffic stays on `127.0.0.1`.

## Linux sandbox: Solana staging

The [staging run](sandbox.md#solana-staging) sends read-only JSON-RPC calls through each proxy to `https://solana.coin.ledger-test.com`. It uses the original [k6 script](k6/bench-solana.js) and [TOML configuration](k6/lobster-solana.toml). This run measures end-to-end latency at fixed request rates. Only `--solana-staging` enables this workload in [sandbox.py](sandbox.py).

The first run stopped on Blood `large` after three failed HTTP checks and 29 dropped iterations. All 12,160 HTTP checks passed on the second run. For `large`, Blood used 28.5 MiB of sampled peak RSS, Rust 47.5 MiB and Scala 371.2 MiB. The p99 latency was 179.7 ms for Blood, 97.5 ms for Rust and 106.4 ms for Scala.

## Linux sandbox: original k6 workload (historical builds)

The [sandbox run](sandbox.md) uses the saturation workload from the [Rust study](https://github.com/LedgerHQ/lobster/pull/454). All three proxies use one direct endpoint and the same mock node. The Rust repository contains a separate `bench.rs` program. The published saturation table used `bench.js` on the sandbox.

For 1 MiB responses, Rust handled 6,337 requests/s, Blood 5,114 and Scala 3,752. Blood had the highest throughput for `batch10` and `mixed` in this run. Rust had the lowest p99 in all five scenarios. The `mixed` scenario selects a request type at random. All calls still go to one endpoint. The [sandbox report](sandbox.md) includes earlier builds and the memory cost of the changes.

## Proxy behavior

At startup, [config.blood](src/config.blood) resolves named TOML references into a graph. It rejects cycles and missing references. Frontends select a root by HTTP path. The [dispatcher](src/dispatch.blood) supports exact and regular expression matches, query parameters, method filters, rewrites, weighted balancing and fallback. Reactors share routing state, rate limits, [cache entries](src/cache.blood) and in-flight requests for coalescing.

The [server](src/main.blood) shares one loopback TCP listener across up to 32 HTTP reactors. The CPU count and available task carriers limit the reactor count. Each reactor owns the connections it accepts and its upstream connection pool. One host can use all 64 idle slots in that pool.

By default, any reactor can accept the next connection. The experimental command `./lobster-blood --round-robin config.toml` gives each reactor one turn per cycle. Only a successful accept advances the turn. Keep-alive requests stay on the same reactor. If the next reactor is busy, new connections wait and other reactors can wake repeatedly.

[Request handling](src/rpc.blood) validates the complete request before dispatch. If the frontend points directly to an endpoint, the proxy forwards the original body and skips the balancer lock. Otherwise, it groups calls by endpoint and returns `-32601` with the original ID for each denied call.

```text
POST → parse → route
  one endpoint   → PipeLane → check response fragments → client
  split batch    → bounded queue → workers → per-group channels → Pull → client
  all denied     → local JSON-RPC errors
```

For one endpoint, the reactor reads more upstream data as the downstream queue drains. This path supports HTTP/1.1 keep-alive. The [Blood gateway example](https://github.com/anomalyco/blood/tree/v0.0.26/examples/llm-gateway) also uses `PipeLane.Live`. We return `Outcome.Pipe` on the reactor because worker responses close the connection in Blood 0.0.26.

The reactor requests chunks of up to 64 KiB. [CaptureReads](src/owned.blood) moves each upstream buffer to a map on that reactor. `pipe_chunk` takes the buffer by flight ID and checks the bytes in place. The next reactor step clears any buffers that a closed connection left behind. This avoids a copy between the two hooks. The HTTP library still copies bytes into HTTP frames.

For a [split batch](src/split.blood), up to four workers read the upstream responses in parallel. The queue holds 128 jobs. If the queue cannot accept all groups, the proxy returns 503. Each group has room for two 32 KiB chunks in its channel.

Each worker records the object boundaries in each chunk. The proxy can keep one additional chunk per group while it sends the objects. After each complete object, the proxy checks the other groups in turn. A partial object keeps its place until its closing brace arrives. A slow backend can still delay other groups during that interval. The proxy copies partial ranges and reuses whole buffers where possible. `Pull` closes the client connection after the response.

The [scanner](src/tokens.blood) tracks nested objects, arrays, strings and escapes across reads. The [decoder](src/response.blood) checks the compact response envelope and matches IDs against pending calls. These checks cover a subset of the JSON grammar.

Between objects, the proxy can return JSON-RPC errors for pending IDs. If an object ends prematurely after output starts, the proxy aborts the stream. It cannot change the HTTP status after it sends the headers.

Limits: 8 MiB per upstream response and per merged stream, 64 KiB per envelope, 5 seconds per upstream request. The prototype accepts HTTP POST requests with IDs. It supports a subset of the Lobster configuration and ignores extra options. It has no WebSockets, periodic health probes, JSON-RPC failover or telemetry.

The listener only accepts local HTTP connections. Upstreams must use `http://127.0.0.1:<port>` or the exact Solana staging URL above. Blood 0.0.26 ships an [unaudited TLS 1.3 implementation](https://github.com/anomalyco/blood/blob/v0.0.26/pkg/http/README.md). Do not use this prototype in production.

## Historical macOS comparison with a method switch

These results used the **buffered** prototype at `4c8ccf01` on an Apple M1 Max. The Go harness waits for all clients to finish before it reads RSS. These samples miss temporary allocations under load.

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

## Run the macOS harness with the current proxy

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
go vet bench.go bench_test.go stream_test.go
go test -race bench.go bench_test.go stream_test.go
go test -race bench.go bench_test.go stream_test.go -round-robin
```

3. Run one proxy at a time. Each command prints CSV to standard output.

```sh
go run bench.go -- java -Xms512m -Xmx512m -jar ../../target/lobster-uber.jar
go run bench.go -- ../../../lobster-rust-study/poc/target/release/lobster-rs
go run bench.go -- ./lobster-blood
```

## What the macOS harness measures

The separate [network tests](stream_test.go) hold the last bytes upstream until the client receives a fragment. `TestMergeBetweenObjects` makes backend A pause after object 1. Only after the client receives object 2 from backend B can A send object 3. The tests also cover direct requests, truncation and duplicate submissions.

`TestUpstreamReuseAcrossBursts` sends five waves of 16 simultaneous requests. On macOS, the previous pool limit caused 48 upstream connections and exhausted local ports under sustained load. The current proxy reuses the first 16 connections across all five waves. The full macOS harness checked 1,074,618 responses across 12 measurements with this build.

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
