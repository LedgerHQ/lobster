# Sandbox saturation test, 2026-12-31

Rust had the highest throughput and the lowest p99 in all five scenarios. Blood reached 82% to 98% of Rust throughput. Blood had a higher p99 than Scala for `large` and `mixed`. This is one run per scenario. Small differences can reflect run-to-run variation.

Each cell shows **HTTP requests/s · p99 ms · CPU cores · maximum sampled RSS in MiB**.

| Scenario | Rust | Scala | Blood |
|---|---:|---:|---:|
| small | 66,550 · 2.43 · 7.45 · 72.2 | 27,748 · 5.46 · 24.27 · 2,408.3 | 62,449 · 2.90 · 8.80 · 4.5 |
| medium | 50,192 · 3.19 · 10.64 · 114.1 | 24,374 · 5.88 · 24.23 · 2,404.7 | 47,778 · 3.52 · 10.32 · 40.8 |
| large | 6,579 · 7.07 · 23.39 · 273.8 | 3,901 · 10.74 · 27.41 · 2,410.6 | 5,378 · 11.76 · 15.22 · 50.7 |
| batch10 | 51,278 · 3.52 · 7.07 · 100.4 | 23,834 · 5.99 · 24.12 · 2,423.4 | 50,212 · 3.68 · 8.00 · 50.7 |
| mixed | 37,241 · 5.47 · 17.41 · 327.8 | 18,364 · 10.92 · 27.66 · 2,426.4 | 32,156 · 16.68 · 13.72 · 55.7 |

For 1 MiB replies, Blood went from 594 to 5,378 requests/s. Its maximum RSS sample rose from 37.5 to 50.7 MiB. The new version changed concurrency, response checks and buffering together. The measurements cannot isolate the cost of streaming. The proxies ran at different throughput levels. Scala also preallocated a 2 GiB heap.

## Protocol

The [Rust study](https://github.com/LedgerHQ/lobster/pull/454) used `sbx-sbg3-backend-01` (48 vCPUs, x86_64, Linux 6.8). This run used the same host, k6 1.6.1, [bench.js](k6/bench.js), [lobster-direct.toml](k6/lobster-direct.toml) and `mock-rpc-linux` with zero artificial delay. The SHA-256 checks in [sandbox.py](sandbox.py) pin all three harness files.

```text
k6 → 127.0.0.1:18082 → HttpEndpoint → 127.0.0.1:19900
```

Each proxy ran separately, with one process for all five scenarios. Each scenario had a 5-second warmup and one 10-second measurement. The December 6 k6 summaries confirm the measurement duration and client counts. The warmup follows the sandbox harness. The large case used 32 virtual users. All other cases used 64.

The mock returned 24,714-byte blocks and 1,048,243-byte logs. `batch10` counts HTTP batches per second. `mixed` randomly selects small (60%), medium (20%), large (10%) or batch10 (10%). The random sequence differs across runs.

Before measurement, [sandbox.py](sandbox.py) compared the four complete JSON-RPC responses from each proxy with the mock. It checked IDs and results independent of batch order. All 5,081,436 measured requests passed the HTTP 200 check. The original k6 script discards bodies during measurement. For `large`, k6 received 1,048,656 bytes/request through Rust, 1,048,679 through Scala and 1,048,657 through Blood. These averages include HTTP framing (`data_received.count / http_reqs.count`).

The benchmark uses the same inputs for each proxy. Blood checks envelopes and IDs but treats nested results as opaque. The [network tests](stream_test.go) cover concurrent sub-batches and interrupted responses separately. The direct configuration never splits a batch. The separate Solana staging test requires HTTPS and did not run.

## Reproduce on the sandbox

Use Python 3.12 and the existing `~/bench-harness` directory on the sandbox. The mock executable stays on the sandbox. The runner uses the original files there. The two text files in `k6/` match them byte for byte.

From `poc/blood/`, build the Linux proxy and select a new output directory:

```sh
blood pkg fetch
blood --frozen build --release -o ./lobster-blood
python3 sandbox.py ../sandbox-results
```

The runner saves the k6 summaries and logs in that directory. It prints the measurements to standard output. The default Rust and Scala paths refer to the existing sandbox artifacts. `--rust`, `--scala`, `--blood` and `--harness` override the paths.

| Proxy | Build | SHA-256 of executable or JAR |
|---|---|---|
| Rust | `~/lobster-rust-poc/target/release/lobster-rs` | `441845c981d0272cb2ff419f4de35b30468a97b8fef0ac9f4d1bd94d8f877d1c` |
| Scala | `~/lobster-bench/target/lobster-uber.jar`, Java 21.0.10, `-Xms2g -Xmx4g -XX:+AlwaysPreTouch` | `9038c36222d36b61d2c34b7ea42b6059de181f5207612ef5499c68b0d7bd2634` |
| Blood, streaming | `d83a786b`, Blood 0.0.26, release | `a3b08b09033f1e1e17b603d6770570dbda2a4db82075b961892593044fdbfe11` |
| Blood, buffered | `4c8ccf01`, Blood 0.0.26, release | `2bc177cdc85d4883c506edc6ff88c9616416948525b80d83909239434580958a` |

## Measurements

CPU cores are the change in proxy CPU seconds divided by 10. The runner samples `VmRSS` every 50 ms while k6 runs. `max_sample_mib` can miss short peaks. `end_mib` is the RSS after k6 exits. `lifetime_hwm_mib` is `VmHWM` since proxy startup and includes warmups and earlier scenarios.

### Streaming run

```csv
proxy,scenario,vus,requests,req_s,p50_ms,p99_ms,cores,max_sample_mib,end_mib,lifetime_hwm_mib
rust,small,64,665642,66550.2,0.736,2.429,7.45,72.2,72.2,76.9
rust,medium,64,501951,50191.7,1.010,3.187,10.64,114.1,98.8,136.3
rust,large,32,65823,6579.4,4.626,7.073,23.39,273.8,133.3,273.8
rust,batch10,64,512840,51277.8,0.925,3.520,7.07,100.4,97.1,273.8
rust,mixed,64,372534,37241.3,1.179,5.471,17.41,327.8,192.0,338.8
scala,small,64,277508,27747.7,1.881,5.458,24.27,2408.3,2393.9,2408.3
scala,medium,64,243812,24374.1,2.222,5.884,24.23,2404.7,2404.7,2408.3
scala,large,32,39032,3900.5,7.913,10.738,27.41,2410.6,2410.6,2414.1
scala,batch10,64,238405,23834.1,2.270,5.992,24.12,2423.4,2423.4,2423.4
scala,mixed,64,183789,18363.5,2.574,10.915,27.66,2426.4,2426.4,2426.4
blood,small,64,624543,62449.1,0.760,2.896,8.80,4.5,4.5,4.5
blood,medium,64,477828,47778.4,1.045,3.523,10.32,40.8,39.9,40.8
blood,large,32,53819,5378.4,5.440,11.756,15.22,50.7,50.7,50.7
blood,batch10,64,502159,50212.1,0.924,3.681,8.00,50.7,50.7,50.7
blood,mixed,64,321751,32155.7,0.983,16.677,13.72,55.7,55.3,55.7
```

### Earlier run with buffered Blood

The earlier runner checked only `eth_blockNumber` before measurement. The synchronous handler waited for each complete reply. All 3,178,832 measured requests passed the HTTP 200 check.

```csv
proxy,scenario,vus,requests,req_s,p50_ms,p99_ms,cores,max_sample_mib,end_mib,lifetime_hwm_mib
rust,small,64,660227,66018.3,0.742,2.497,7.45,66.6,65.8,70.9
rust,medium,64,481818,48174.6,1.056,3.321,10.38,94.8,81.5,128.8
rust,large,32,62571,6253.8,4.890,7.435,22.58,277.7,128.5,283.5
rust,batch10,64,488620,48854.0,0.975,3.718,6.90,89.3,89.3,283.5
rust,mixed,64,354179,35405.4,1.259,5.685,16.68,299.7,173.8,323.9
scala,small,64,268589,26852.1,1.939,5.506,24.03,2408.0,2393.6,2408.0
scala,medium,64,236511,23646.3,2.294,5.986,24.16,2405.6,2406.0,2408.6
scala,large,32,36792,3676.7,8.417,11.304,26.79,2416.9,2416.9,2416.9
scala,batch10,64,235350,23530.5,2.299,6.071,24.00,2427.8,2427.8,2435.6
scala,mixed,64,179850,17970.5,2.619,11.271,27.71,2428.5,2428.5,2435.6
blood,small,64,52465,5245.6,12.034,15.859,0.63,3.8,3.8,3.8
blood,medium,64,41435,4136.9,15.461,20.100,0.65,4.5,4.5,4.5
blood,large,32,5977,594.4,52.659,64.400,0.86,37.5,37.5,37.5
blood,batch10,64,43178,4314.6,14.741,18.696,0.60,37.5,37.5,37.5
blood,mixed,64,31270,3122.4,20.090,30.037,0.73,37.5,37.5,37.5
```
