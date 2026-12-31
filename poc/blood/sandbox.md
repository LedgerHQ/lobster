# Sandbox saturation test, 2026-12-31

Rust had the highest throughput in all five scenarios. For 1 MiB replies, Rust handled 6,254 requests/s, Scala 3,677 and Blood 594. Blood used 0.86 CPU cores in that scenario. Its handler waits for each upstream reply before it returns to the server loop.

The maximum RSS sample for Blood was 37.5 MiB with 32 clients. Rust reached 277.7 MiB at 10.5 times the throughput. Equal client counts do not imply equal upstream concurrency. This comparison cannot establish a memory advantage at equal throughput or isolate the effect of streaming.

## Protocol

The [Rust study](https://github.com/LedgerHQ/lobster/pull/454) used `sbx-sbg3-backend-01` (48 vCPUs, x86_64, Linux 6.8). This run used the same host, k6 1.6.1, [bench.js](k6/bench.js), [lobster-direct.toml](k6/lobster-direct.toml) and `mock-rpc-linux` with zero artificial delay. The SHA-256 checks in [sandbox.py](sandbox.py) pin all three harness files.

```text
k6 → 127.0.0.1:18082 → HttpEndpoint → 127.0.0.1:19900
```

Each proxy ran separately, with one process for all five scenarios. Each scenario had a 5-second warmup and one 10-second measurement. The December 6 k6 summaries confirm the measurement duration and client counts. The warmup follows the sandbox harness. The large case used 32 virtual users. All other cases used 64.

The mock returned 24,714-byte blocks and 1,048,243-byte logs. `batch10` counts HTTP batches per second. `mixed` randomly selects small (60%), medium (20%), large (10%) or batch10 (10%). The random sequence differs across runs.

All 3,178,832 measured requests passed the HTTP 200 check. The original script discards response bodies. Only the startup probe checks a JSON-RPC result and ID. The separate Solana staging test requires HTTPS and did not run.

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
| Blood | `4c8ccf01`, Blood 0.0.26, release | `2bc177cdc85d4883c506edc6ff88c9616416948525b80d83909239434580958a` |

## Measurements

CPU cores are the change in proxy CPU seconds divided by 10. The runner samples `VmRSS` every 50 ms while k6 runs. `max_sample_mib` can miss short peaks. `end_mib` is the RSS after k6 exits. `lifetime_hwm_mib` is `VmHWM` since proxy startup and includes warmups and earlier scenarios.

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
