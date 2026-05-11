# Investigation — Atlas eth-mainnet indexer crash, 2026-05-08

Sister document to [`investigation-gap-issue.md`](./investigation-gap-issue.md). That one analysed the Solana incident under the assumption Lobster was at fault; this one analyses a similar-looking gap on Ethereum mainnet and reaches a different conclusion.

---

## Incident summary

- **Date** — 2026-05-08, 04:50‑04:51 UTC
- **Symptom** — `lobster_remote_request_number{instance_name:atlas-eth-mainnet-node, remote.name:atlas-eth-mainnet-node-geth-n1}` drops 200× in one minute (5544/min → 27/min). Then to zero between 05:10 and 06:22. Recovery is partial (~270/min, no `eth_call` traffic). On 2026-05-11 08:34 someone restarts the dead pod.
- **Initial framing** — looked identical to the Solana pattern from the sister doc: `lobster_remote_health = 1` while `batch_number = 0`.
- **Actual cause** — the dominant client of this Lobster deployment, the Atlas indexer pod in FSN, suffered a 47‑second JVM thread starvation followed by an fs2 stream cascade that killed the entire indexing pipeline. The pod then stayed alive but inactive ("zombie") for 3 days because the k8s liveness probe did not detect stream death.

---

## Architecture context (what we discovered while investigating)

### Who actually hits Lobster for ETH mainnet

| Service | `node.uri` (resolved) | Goes through Lobster? |
|---|---|---|
| Atlas **API** | `http://atlas-eth-mainnet-node-lobster:8082` (from `api.conf:15` and `common.conf:4`) | **Yes** |
| Atlas **Indexer** | `http://atlas-eth-mainnet-node-lobster:8082` (inherited from `common.conf:4`; indexer.conf doesn't override) | **Yes** |
| Atlas **Pending** | `http://atlas-eth-mainnet-node-geth-n1:8545` (via `common.node.http.uri` + `__NODE_HOST__` substitution from `mapping.yaml`) | **No — directly to geth** |
| A4 | `atlas.atlasUri` (talks to Atlas API) | Indirectly |

Source: `repos/backend-blockchain-services/deploy/production/atlas/kustomize/atlas-eth-mainnet/`.

The 88% of `eth_call` traffic and the heavy contract/balance reads come from **Atlas API**. The `eth_blockNumber`-every-second comes from the Atlas indexer's `nodeHeightRefresher` (`atlas-v2/modules/common/indexer/state/IndexerState.scala:70-77`).

### Lobster topology (for context)

```
Switch (default healthMode = AlwaysEnabled → always returns true)
└─ default → FallBack
   └─ FallBack(geth, erigon)
      └─ FallBack(geth→erigon, intNode)
         └─ FallBack(…, quickNode)
```

Notes:
- `gethNode` has **no `timeout`** configured in the TOML (`toml-verif/deposit/atlas-eth-mainnet-node.toml:16-20`)
- `LobsterClient.of` defaults to `maxTotal = maxPerKey = 400` (`src/main/scala/lobster/LobsterClient.scala:23`)
- Health check on `gethNode` is `Periodic { period = 1s, action = CheckJrpc(eth_chainId) }`
- The Periodic health check uses the **same Ember client pool** as RPC calls (`SimpleInterpreter.scala:113`)

### k8s probes on Lobster

From `repos/backend-blockchain-services/helm/lobster-standalone/templates/lobster-standalone.yaml`:
- Liveness: `/admin/probes/healthz` → always `Ok()` (`LobsterServer.scala:190`)
- Readiness: `/admin/probes/health` → `remote.healthCheck` → traverses `Switch.healthCheck` which is `IO.pure(true)` under `AlwaysEnabled` mode (`Switch.scala:75`)

**Implication**: the readiness probe is structurally incapable of detecting any upstream issue. It only fails if the JVM itself is dead.

---

## Timeline (from cross-referenced data sources)

| Time (UTC) | What | Source |
|---|---|---|
| 03:24‑04:39 | Normal ETH indexing, 12 s/block, indexer at head | indexer logs + Lobster CSVs |
| **04:40** | Lobster→geth TTFB spike to 5374 ms (one-minute event) | `http-ttfb-to-remote-ms (1).csv` |
| 04:41‑04:49:38 | Lobster→geth TTFB returns to 250‑750 ms. Indexer keeps logging "node height is X — 1 blocks to index" at 12 s cadence | both |
| **04:49:23** (inferred) | First Hikari housekeeper expected run that won't happen on time | derived from `delta=47s` at 04:50:10 |
| **04:49:50** | First `HikariPool-1 - Failed to validate connection (This connection has been closed.)` | indexer logs |
| 04:49:58 | 7 connection failures in 1 ms — server-side close burst | indexer logs |
| 04:50:08 | 8 more dead connections | indexer logs |
| **04:50:10.901** | `HikariPool-1 - Thread starvation or clock leap detected (housekeeper delta=47s666ms)` | indexer logs |
| **04:50:18.954** | `[DownloadBlocks] - Execution - an error occurred during init insert of 25048051` (failure on `Extract.scala:34-43`) | indexer logs |
| 04:50:18.957 | 4 streams (Receipts/Traces/IntegrityCheck/ChainIntegrityCheck) terminate as collateral via `parJoinUnbounded`. Repair streams cancelled via `.concurrently` | indexer logs + `Indexer.scala:91-101` |
| **04:51** | `lobster_incoming_request_number{remote.name:entrypoint}` drops from ~1300/min to ~27/min | `sum-lobster-incoming-request-number-…csv` |
| 04:51:21.405 | Second pause: `housekeeper delta=1m10s504ms` (70.5 s) | indexer logs |
| 04:51:51 | Last log line emitted | indexer logs |
| **05:10‑06:22** | Total silence: `entrypoint = 0`, `geth_req = 0`. Other FSN indexer + API alone visible (~270/min `eth_blockNumber` etc.) | Lobster CSVs |
| 06:23‑07:28 | Surviving pods generate ~270/min trickle (probe-like queries only, no `eth_call`) | Lobster CSVs |
| 07:29‑07:33 | All 3 Lobster pods report `health=0` simultaneously → fall back routing → entrypoint=273/min but geth_req=34/min. **Lobster behaved correctly here.** | Lobster CSVs |
| 07:34+ | Two Lobster pods recover, **4fh9x stays stuck at `health=0`** for 15+ min | Lobster CSVs |
| 2026-05-11 08:34 | Indexer pod manually restarted: `Cancelling Indexer server HTTP server` / `Creating Ethereum client using http://atlas-eth-mainnet-node-lobster:8082 as remote` | indexer logs |

---

## What we checked, and what each check eliminated

### 1. Lobster's role as direct cause

| Check | Source | Verdict |
|---|---|---|
| Did Lobster drop traffic at 04:51? | `lobster_remote_request_number` | Yes, but… |
| Did Lobster receive traffic during 05:10‑06:22? | `sum-lobster-incoming-request-number-…csv` (entrypoint filter) | **No — entrypoint = 0**. Clients had stopped sending. |
| Was Lobster→geth latency anomalously high right before? | `http-ttfb-to-remote-ms (1).csv` | One spike at 04:40 (5374 ms), then back to normal until 04:51 |
| Have similar TTFB spikes happened without crash? | `other-http-ttfb-to-remote-ms.csv` (2026-05-06 window) | **Yes — four ≥5000 ms spikes on 2026-05-06, peak at 5634 ms, no crash**. The 08/05 spike (5374 ms) was smaller than the 06/05 peak. |
| Did Lobster's eth_call success rate drop before 04:51? | `remote-request-success-ratio.csv` | At 04:50, `eth_estimateGas` 100→78.6 %, `eth_call` 90→87 %. But these are *consequences* of geth being slow, not Lobster failing. |
| Did Lobster's behaviour at 04:50 look anomalous? | Various | No — TTFB normal (500 ms), 5544 req/min still being forwarded |

**Conclusion**: Lobster did not initiate the cascade.

### 2. Indexer JVM as direct cause

We built a diagnostic dashboard and pulled container/k8s metrics from 2026-05-07 10:00 → 2026-05-11 13:00 (`investigation/indexer-investigation/`).

| Hypothesis | Metric checked | Verdict |
|---|---|---|
| Heap pressure → Full GC death spiral | `kubernetes.memory.usage` | **Eliminated**. RSS stays at 0.73‑0.77 GB throughout (min 0.52 GB, max 3.54 GB on the whole period; flat at 0.75 GB in the 02:00‑05:30 window of the crash). No upward trend before 04:50. No OOMKilled. |
| CPU throttling (noisy neighbour via cgroup) | `container.cpu.throttled.periods` | **Eliminated**. Counter stays at 0 for the entire 4-day period. |
| Thread explosion | `container.pid.thread_count` vs `thread_limit` | **Eliminated**. 85 threads stable. Limit (308 974) never approached. |
| Pod restart by k8s | `container.uptime`, `kubernetes_state.pod.age` | **Eliminated**. Uptime monotonic — never resets. Pod stayed alive 9+ days before crash, then continued for 3 more days zombie before manual restart on 05-11. |
| Liveness probe failure | `kubernetes.liveness_probe.failure.total` | **Eliminated**. Counter stayed at 4 throughout. `success.total` kept incrementing at ~360/h (1 probe / 10 s) including during the zombie period. |
| Pod marked unready | `kubernetes_state.pod.ready` | **Eliminated**. Stayed at 0.3 (k8s never saw an issue). |
| Block 25048051 was anomalously large | (not checked — no data on geth-side response sizes) | Unverified |

**Conclusion**: the 47 s thread starvation was real, but is **not** explained by heap, CPU, thread, or restart. The JVM remained "alive" the whole time.

### 3. Host as direct cause

| Check | Verdict |
|---|---|
| k8s events on `prd-fsn1-atlas-1047-worker-03` at 04:49‑04:51 | **No events reported** (user verified) |
| Live-migration / clock-leap signature | Not directly observable from available metrics |

**Conclusion**: the most likely "external" cause (host VM migration / clock leap) is **not supported by available evidence**. It is not fully eliminated since some host-level events may not propagate to k8s events.

### 4. Cascade behaviour (code analysis)

Read in `repos/atlas-v2/modules/common/indexer/`:

- `state/IndexerState.scala:70-77` — `nodeHeightRefresher` calls `prober.head` (= `eth_blockNumber`) every `period = 1 s` (`EthereumIndexerConfig.scala:17`)
- `step/Extract.scala:34-43` — `initInsert` wraps `extractor.prepareInitInserts(data).transact(xa)` with `.onError(error("an error occurred during init insert of $height"))`
- `Indexer.scala:62-91`:
  ```scala
  blockInsertStream
    .concurrently(repairStream)
    .concurrently(eventProducer)
    .concurrently(state.nodeHeightRefresher)
  ```
  where `blockInsertStream` is itself `enabledSteps.parJoinUnbounded`.
- `Indexer.scala:73` — `loop.recoverWith { case e: SQLException => Stream.eval(reorgAttempt(e)) >> loop }` — **only recovers `SQLException` subclasses**. Other exceptions (e.g., wrapping types from doobie, `BatchUpdateException`, `IOException`) bypass the recover.

The 5 simultaneous error log lines `[X] - repair stream finished with error` are explained by:
1. `DownloadBlocks` indexing stream throws
2. `parJoinUnbounded` cancels its 4 sibling indexing streams
3. The outer `.concurrently(repairStream)` cancels the 5 repair streams
4. Each repair stream's `onFinalizeCase` (`Step.scala:98`) logs `fatal("repair stream finished with error", e)` on `Errored`

The fact that the parent error survives the recoverWith means the stream terminates definitively.

### 5. Why the indexer stayed zombie for 3 days

- `start: IO[Unit] = (indexingStream.compile.drain, server.useForever).parTupled.void` (`Indexer.scala:38`)
- `parTupled` means: if `indexingStream.compile.drain` finishes (with error), the `server.useForever` is also cancelled, the program exits
- **But it didn't exit** — uptime kept incrementing for 3 days. Why?

Two possible interpretations, neither verified:
- The fatal error didn't fully propagate out of `indexingStream.compile.drain` (maybe blocked in finalizers, maybe in `parTupled`'s race-cancel semantics)
- Or the JVM stayed up for some other reason (deadlocked finalizer, hung `onFinalize`)

This deserves a separate code read. The cascade we observed in logs (`Terminating Atlas repair stream following an unexpected error`) is the **repair** stream's outer finalizer (`Indexer.scala:108`), not the outermost `indexingStream` one. So the outer stream may have been holding on to something.

### 6. Lobster 4fh9x stuck-at-0 (separate bug, also confirmed)

At 07:29 all three Lobster pods correctly detected that geth was unhealthy and started routing around it via the Fallback chain. Two recovered at 07:34, **4fh9x stayed stuck at `health=0` for the remaining 15 min of the dataset.**

This is the same Ref-staleness root cause as in [`investigation-gap-issue.md`](./investigation-gap-issue.md), just on the false side instead of the true side:
- `SimpleInterpreter.scala:75` — `tick.andWait(period).foreverM.background.as(ref.get)` is sequential
- If the `check` IO blocks on a pool slot (because pending RPC requests are using all 400 slots and `gethNode` has no `timeout` configured), the Ref isn't updated
- The Ref keeps emitting its last value (here `false`) until either the JVM is restarted or the stuck operation unblocks

This bug is independent of the indexer crash. It would surface in any future "geth blips once and recovers" scenario.

---

## Current best hypothesis for the JVM pause

The 47 s and 70 s `housekeeper delta` events on 2026-05-08 04:50‑04:51 remain **structurally unexplained** by available data. The remaining plausible causes, weighted by available evidence:

1. **DB‑side / network‑to‑db event (≈35%)** — the simultaneous death of 7 Postgres connections in 1 ms at 04:49:58, then 8 more 10 s later, is a strong signal that *server-side* something closed sessions in batch. If a network blip between `worker-03` and `prd-fsn1-atlas-1047-db-01` (the DB this indexer pod uses) lasted 30+ seconds, all the synchronous JDBC operations would block their threads, potentially starving the cats-effect compute pool. **The other FSN indexer pod (`indexer-1` on `db-02`) appears not to have crashed** — consistent with the issue being scoped to `db-01` or its network path.

2. **JVM/runtime pause without mem/CPU signal (≈30%)** — JIT compilation hang, biased-lock revocation, native code blocking. Rare but documented.

3. **Host event not surfaced in k8s events (≈20%)** — live migration, clock leap, kernel I/O stall. Not all such events propagate to k8s, especially on Hetzner bare-metal.

4. **Bug in cats-effect/fs2 runtime (≈10%)** — known historical issues with `parJoin` deadlocks under certain edge cases.

5. **Lobster as direct cause (≈5%)** — see "What we checked / 1." above for the four pieces of evidence against this.

---

## Open questions / things to verify

To definitively close this investigation:

1. **Postgres / network**:
   - Logs of `prd-fsn1-atlas-1047-db-01` at 04:49‑04:51 UTC on 2026-05-08
   - Datadog network metrics between `worker-03` and the DB host (latency, dropped connections)
   - Did `pg_stat_activity` show abnormal session terminations?

2. **Behaviour of the other indexer pod**:
   - Did `indexer-1` (FSN) experience any Hikari issues at the same time?
   - Did the indexers in BHS/RBX clusters show any anomaly at 04:50 UTC on 2026-05-08?

3. **JVM-level metrics** (not collected on the indexer today):
   - `process_runtime_jvm_gc_duration_seconds` per minute around 04:50
   - `process_runtime_jvm_memory_usage_after_last_gc_bytes` to see real heap (vs RSS)
   - `process_runtime_jvm_threads_count` per minute (we only have 30-min average)
   - Datadog has an annotation pulling these from `9464/metrics` per `helm/atlas/templates/indexer.yaml:131-145` — they should be queryable

4. **Block 25048051 content** (probably the lowest-value lead, but easy):
   - `eth_getBlockByNumber(25048051)`: number of transactions, payload size
   - `debug_traceBlockByNumber(25048051)`: trace payload size

---

## Fixes worth doing regardless of the trigger

These fixes do not require knowing the exact root cause — they all reduce blast radius of any future similar event.

### Indexer side (atlas-v2)

1. **Wrap each step in retry/restart-with-backoff.** A single failed `initInsert` should not tear down 5 streams + repair via `parJoinUnbounded`. Either replace `parJoinUnbounded` with per-step restart, or broaden the `recoverWith` clause at `Indexer.scala:73` to include the non-`SQLException` failure modes we see (BatchUpdateException, connection-closed IOException).
2. **Liveness probe must reflect stream health.** Today `/_health` on port 9877 returns OK while the indexing pipeline is dead. At minimum: track "indexer height has advanced in the last N minutes when expected to be at head". If not, fail readiness/liveness.
3. **Bound the per-pod buffer for traces/receipts.** `tracesDownloader.fetchConcurrency = 8` × multi-MB ETH trace responses is the worst-case fan-out. Even though we did not see OOM here, this is a load-bearing risk under slow upstream.
4. **Set `maxLifetime` on HikariCP to be lower than server-side `idle_in_transaction_session_timeout`** — the Hikari log line literally suggests this.

### Lobster side

5. **Configure `timeout` on the `gethNode` endpoint** in the eth-mainnet TOML (`toml-verif/deposit/atlas-eth-mainnet-node.toml:16-20`). Without it, the 4fh9x stuck-Ref bug will recur.
6. **Separate HTTP client for periodic health check** — see sister doc's recommendation. This prevents pool exhaustion from starving the health check (which is what creates the stale Ref).
7. **Make health metric reflect Signal transitions, not Ref reads on routing** — the `study/healthcheck-signals` branch (`aff052f feat: replace healthCheck IO[Boolean] with Signal-based Check type`) already addresses this. Merge.
8. **`Switch.healthCheck` defaults to `AlwaysEnabled`** — meaning the readiness probe `/admin/probes/health` is effectively the same as the liveness probe `/admin/probes/healthz`. Either change the default to `AnyHealthy`, or document that readiness is intentionally a no-op (so operators don't expect it to catch upstream issues).
9. **Fix `lobster_remote_http_pool_connections` semantics** — `LobsterClient.scala:56` reads `client.state.flatMap { (total, _) => m.record(total.toLong, …) }` but the first element of http4s Ember's `state` is the count of *idle* connections, not total. The metric is currently misnamed.

---

## TL;DR

- The 2026-05-08 04:50 incident was **not caused by Lobster**, though it looked superficially like the Solana case.
- The trigger was a 47‑second JVM thread starvation in the Atlas indexer FSN pod. The cause of that starvation is not conclusively identified by current data — most likely Postgres‑side network event affecting one specific pod, possibly a host-level pause not visible in k8s events.
- The starvation killed 8+ idle Postgres connections, the next DB write failed, and the fs2 `parJoinUnbounded` cascade tore down all 5 indexing streams + the 5 repair streams in 3 ms.
- The k8s liveness probe (`/_health`) does not check stream health, so the zombie pod ran for **3 days** before being manually restarted.
- The Lobster bug from the sister doc (4fh9x stuck health=0 after 07:29) is **separately confirmed by this incident's data**, but is a secondary issue that did not initiate the cascade.

Data sources used:
- `investigation/*.csv` — Lobster Datadog metrics
- `investigation/extract-2026-05-11T12_57_27.360Z.csv` — indexer logs around the crash and restart
- `investigation/indexer-investigation/*.csv` — container & k8s metrics via the diagnostic dashboard
- `investigation/indexer-diagnostic-dashboard.json` — the dashboard itself (importable into Datadog)
- `repos/atlas-v2/` — Atlas indexer source
- `repos/backend-blockchain-services/` — production manifests and configs
