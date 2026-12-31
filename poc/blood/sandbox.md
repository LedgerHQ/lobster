# Sandbox saturation test, 2026-12-31

Rust had the lowest p99 in all five scenarios. Blood handled more requests per second for `batch10` and `mixed`. Throughput differed by less than 0.1% for `medium`. Rust led for `small` and `large`. Each scenario has one measurement per build. Small differences can reflect run-to-run variation.

Each cell shows **HTTP requests/s · p99 ms · CPU cores · maximum sampled RSS in MiB**.

| Scenario | Rust | Scala | Blood |
|---|---:|---:|---:|
| small | 67,458 · 2.34 · 7.64 · 60.6 | 26,757 · 5.63 · 23.93 · 2,421.5 | 64,615 · 2.77 · 10.23 · 5.6 |
| medium | 48,944 · 3.19 · 10.56 · 93.7 | 23,637 · 6.10 · 24.03 · 2,420.7 | 48,918 · 3.49 · 12.26 · 72.5 |
| large | 6,337 · 7.29 · 22.87 · 275.1 | 3,752 · 11.13 · 27.13 · 2,426.7 | 5,114 · 11.59 · 17.40 · 106.9 |
| batch10 | 49,124 · 3.65 · 6.87 · 91.3 | 22,891 · 6.27 · 23.30 · 2,434.6 | 50,354 · 3.74 · 9.02 · 106.5 |
| mixed | 35,962 · 5.66 · 17.00 · 321.8 | 17,492 · 11.52 · 26.81 · 2,437.2 | 38,058 · 7.81 · 16.09 · 120.3 |

Compared with `d83a786b`, Blood p99 fell from 16.68 to 7.81 ms for `mixed`. Maximum sampled RSS rose from 55.7 to 120.3 MiB. For `large`, throughput fell from 5,378 to 5,114 requests/s. Blood used less CPU than Rust for `large` and `mixed` and more for the other three scenarios.

The latest Blood build transfers response buffers between reactor hooks. It also changes the reactor limit, idle pool, read size and routing for direct endpoints. The comparison cannot isolate the effect of any one change. The proxies ran at different throughput levels. Scala also preallocated a 2 GiB heap.

## Protocol

The [Rust study](https://github.com/LedgerHQ/lobster/pull/454) used `sbx-sbg3-backend-01` (48 vCPUs, x86_64, Linux 6.8). This run used the same host, k6 1.6.1, [bench.js](k6/bench.js), [lobster-direct.toml](k6/lobster-direct.toml) and `mock-rpc-linux` with zero artificial delay. The SHA-256 checks in [sandbox.py](sandbox.py) pin all three harness files.

```text
k6 → 127.0.0.1:18082 → HttpEndpoint → 127.0.0.1:19900
```

Each proxy ran separately, with one process for all five scenarios. Each scenario had a 5-second warmup and one 10-second measurement. The December 6 k6 summaries confirm the measurement duration and client counts. The warmup follows the sandbox harness. The large case used 32 virtual users. All other cases used 64.

The mock returned 24,714-byte blocks and 1,048,243-byte logs. `batch10` counts HTTP batches per second. `mixed` randomly selects small (60%), medium (20%), large (10%) or batch10 (10%). The random sequence differs across runs.

Before measurement, [sandbox.py](sandbox.py) compared the four complete JSON-RPC responses from each proxy with the mock. It checked IDs and results independent of batch order. All 5,095,154 measured requests passed the HTTP 200 check. The original k6 script discards bodies during measurement. For `large`, k6 received 1,048,656 bytes/request through Rust, 1,048,679 through Scala and 1,048,544 through Blood. These averages include HTTP framing (`data_received.count / http_reqs.count`).

The benchmark uses the same inputs for each proxy. Blood checks envelopes and IDs but treats nested results as opaque. The direct configuration never splits a batch, even in `mixed`. The [network tests](stream_test.go) cover concurrent sub-batches and interrupted responses separately. In `TestMergeBetweenObjects`, the second backend must deliver its object before the first backend can finish its batch. The separate Solana staging test requires HTTPS and did not run.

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
| Blood, current | `bc799afa`, Blood 0.0.26, release | `869359df3efec8bee8aeede0b28e1cc92ec38334f0f1b41c6c1465538d0ac4f6` |
| Blood, before the pool change | `395bd6ba` with two extra blank lines at the end of `src/owned.blood`, Blood 0.0.26, release | `c43f7e1e2faef3bd5125a9c48e627f632dc04b6bffaed22667c006f0fe153def` |
| Blood, earlier streaming version | `d83a786b`, Blood 0.0.26, release | `a3b08b09033f1e1e17b603d6770570dbda2a4db82075b961892593044fdbfe11` |
| Blood, buffered | `4c8ccf01`, Blood 0.0.26, release | `2bc177cdc85d4883c506edc6ff88c9616416948525b80d83909239434580958a` |

## Measurements

CPU cores are the change in proxy CPU seconds divided by 10. The runner samples `VmRSS` every 50 ms while k6 runs. `max_sample_mib` can miss short peaks. `end_mib` is the RSS after k6 exits. `lifetime_hwm_mib` is `VmHWM` since proxy startup and includes warmups and earlier scenarios.

### Current run

```csv
proxy,scenario,vus,requests,req_s,p50_ms,p99_ms,cores,max_sample_mib,end_mib,lifetime_hwm_mib
rust,small,64,674611,67457.6,0.734,2.336,7.64,60.6,59.1,66.8
rust,medium,64,489503,48944.3,1.048,3.192,10.56,93.7,81.5,115.9
rust,large,32,63397,6336.7,4.820,7.286,22.87,275.1,133.3,278.4
rust,batch10,64,491276,49123.5,0.971,3.653,6.87,91.3,91.3,278.4
rust,mixed,64,359744,35961.6,1.230,5.659,17.00,321.8,185.9,343.9
scala,small,64,267629,26756.5,1.948,5.631,23.93,2421.5,2402.7,2421.5
scala,medium,64,236429,23636.7,2.295,6.104,24.03,2420.7,2420.7,2421.5
scala,large,32,37539,3751.5,8.237,11.128,27.13,2426.7,2426.7,2426.7
scala,batch10,64,228977,22891.2,2.356,6.271,23.30,2434.6,2434.6,2434.6
scala,mixed,64,175046,17492.4,2.694,11.518,26.81,2437.2,2437.2,2437.2
blood,small,64,646199,64615.2,0.739,2.771,10.23,5.6,5.6,5.6
blood,medium,64,489213,48917.8,1.018,3.485,12.26,72.5,71.4,72.5
blood,large,32,51165,5113.9,5.495,11.588,17.40,106.9,106.5,106.9
blood,batch10,64,503637,50353.9,0.922,3.737,9.02,106.5,106.5,106.9
blood,mixed,64,380789,38057.6,1.050,7.813,16.09,120.3,118.0,120.3
```

### Before the pool change

This build passed all 5,150,349 HTTP status checks on Linux. A separate macOS test exhausted local ports. With 16 clients, five bursts opened 48 upstream connections. The default pool kept only eight idle connections per host. The final build lets one host use all 64 idle slots per reactor. We repeated the full sandbox suite with that build.

```csv
proxy,scenario,vus,requests,req_s,p50_ms,p99_ms,cores,max_sample_mib,end_mib,lifetime_hwm_mib
rust,small,64,686052,68600.3,0.722,2.343,7.74,70.3,69.0,79.0
rust,medium,64,504530,50448.5,1.022,3.054,10.90,109.9,92.0,137.9
rust,large,32,62871,6284.7,4.864,7.394,22.69,293.8,121.2,295.8
rust,batch10,64,529656,52960.6,0.909,3.348,7.24,88.1,88.1,295.8
rust,mixed,64,367493,36736.6,1.201,5.607,17.19,315.4,179.9,315.4
scala,small,64,263044,26299.5,2.001,5.652,23.58,2413.6,2401.9,2413.6
scala,medium,64,233039,23296.9,2.335,6.185,23.76,2417.3,2417.3,2417.3
scala,large,32,37080,3705.2,8.339,11.302,26.55,2424.0,2424.0,2424.0
scala,batch10,64,229720,22964.8,2.360,6.165,23.82,2429.0,2429.0,2431.2
scala,mixed,64,175802,17566.8,2.688,11.437,27.37,2430.1,2430.1,2431.2
blood,small,64,648357,64832.0,0.728,2.843,10.31,4.5,4.5,4.5
blood,medium,64,486125,48606.6,1.025,3.497,12.51,69.9,69.9,69.9
blood,large,32,54414,5437.9,5.598,9.628,17.39,115.1,113.4,115.1
blood,batch10,64,497233,49717.0,0.929,3.777,9.07,113.4,113.4,115.1
blood,mixed,64,374933,37475.2,1.075,8.138,15.93,126.9,126.0,126.9
```

### Earlier streaming run

Blood `d83a786b` finished one group before it sent data from the next group. The runner checked all four payloads before measurement. All 5,081,436 measured requests passed the HTTP 200 check.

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
