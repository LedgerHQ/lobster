# Investigation — Lobster Solana Mainnet Outage + post-reboot latency

---

## Issue 1 — Lobster stops responding (500 errors, no metrics, ~10 min before reboot)

### Observed symptoms

- No Lobster metrics for ~10 minutes
- Clients receive HTTP 500 errors
- The internal node was **alive** (normal indexing speed during the gap)
- `batch_duration`: normal values (250ms–2.5s) until 15:14:50 UTC then immediate silence — no progressive degradation
- Last data points before silence: values at 5ms and 0ms (instant connection errors, not slow responses)
- No logs available (pod restarted)

### Identified potential bug — pool exhaustion + stale health check (not confirmed as root cause)

`SimpleInterpreter.scala` creates a single shared HTTP client for both RPC calls **and** the health check:

```scala
client <- Eff.fromResourceIO(LobsterClient.of(...))
check  <- Eff.fromResourceIO(compileHealthCheck(authedClient, remote, remote.healthDesc))
http    = HttpRemote(authedClient, uriWithPath, check, remote.version)
```

The Periodic health check runs in a loop with `tick.andWait(period).foreverM`:

```scala
tick.andWait(period).foreverM.background.as(ref.get)
```

If the connection pool fills up (400 pending connections to the internal node), the health
check can no longer get a slot → it blocks → it no longer updates the `Ref[IO, Boolean]` →
health stays stale at `true` → `FallBack` keeps routing to the internal node →
all new requests wait for a slot that never gets freed → **500 errors**.

### Why this bug alone does not explain the incident

Pool exhaustion requires the node to **never respond** in order to keep slots
blocked indefinitely. Yet the node was alive. If the node responds (even with an error),
the connection terminates, `onFinalize(release)` executes and the slot is released.

Furthermore, the last data points before the silence show values at 5ms and 0ms (instantly
refused connections) — not long pending connections.

**Actual root cause unknown** — pod logs from before the reboot would be required.

### New observation — remote_health = true during the gap

`lobster_remote_health` metrics stayed at **1 (true)** throughout the period where `batch_number` was at 0 (15:16–15:28). The pod did not crash.

What this confirms:
- The **lobster → OTel** pipeline was functional — metrics were being exported, no silence on the export side
- The fiber calling `Instrumented.healthCheck` (and thus `instruments.recordHealth`) **was still running**
- The JVM process was alive (otherwise Kubernetes would have restarted via liveness probe)

What this does **not** prove: the **value** `true`. `HttpRemote.healthCheck` returns `ref.get` (`SimpleInterpreter.scala:75`), a simple `Ref` read. The background fiber (`tick.andWait(period).foreverM.background`) is the only one making real HTTP requests to the node and updating the Ref. If it stopped, the Ref stays stale at `true` — the metric is emitted and received, but its value no longer reflects the actual node state.

This case is exactly what **PR #216** fixes: before this fix, `singleEntrypoint` and `singleAdmin` were not lifecycle-bound. The entrypoint could stop while the admin (which hosts the health check) stayed alive → the pod didn't crash → Kubernetes didn't restart → total silence.

With the fix (`parTupled` + `onFinalize`), if the entrypoint fiber terminates, the admin is also cancelled → the JVM process exits → pod restart.

### How to measure the gap between requests received vs. requests forwarded

The `remote_health=true` + `batch_number=0` gap shows that a counter **upstream** of routing is needed, at the HTTP server level itself:

**Metric added**: `lobster_server_request_total` — counter incremented in `Instrumented` (the single wrapper around the topology root) before delegating to `downstream`, so it fires once per inbound request regardless of routing health. Attribute: `remote.name`.

With this metric, one can distinguish:
- `server_request_total` > 0 **and** `batch_number` ≈ 0 → requests arrive but forwarding fibers are dead (this incident's case)
- `server_request_total` ≈ 0 → clients are no longer sending anything, or the network is cut upstream

Without this metric, the current health proxy is blind to this split.

### Recommended fix

1. **Dedicated HTTP client for health check** — separate the RPC pool from the health check pool in `SimpleInterpreter.scala`
2. **Timeout on the internal node** — add `timeout` in the topology TOML so pending connections get released
3. **`lobster_server_request_total` metric** — counter in `Instrumented` (the single root wrapper around the topology) incremented before delegating to `downstream`, to count requests entering the routing layer

---

## Issue 2 — batch_duration max ~10s post-reboot

### Timer scope

`Instrumented.scala`: timer starts when the body stream is pulled for the first time,
stops when the last frame is consumed and the scope is closed.

**Not measured**: connection pool wait, request sending, header reception.  
**Measured**: body streaming + any blocking in the Pull chain.

### What has been ruled out

**Node latency** — all curl calls from the pod:

| Method                               | Duration |
| ------------------------------------ | -------- |
| `getHealth`                          | 3ms      |
| `getSlot`                            | 2ms      |
| `getBlock` recent, full tx (3.5MB)   | 180ms    |
| `getBlock` cold (~3 days), no tx     | 196ms    |
| `getTransaction` pruned              | 4ms      |
| `getInflationReward` purged epoch    | 3ms      |
| `getInflationReward` valid epoch 963 | 11ms     |

**Switch** — `parTraverse` + `parJoinUnbounded`: no blocking on internal timers.

**Failover — N sequential Helius calls** — `Failover.go` dispatches to Helius
synchronously on each error→success transition within a batch. Theoretically N × 25ms.
**Ruled out**: `request_number / batch_number` ratio with rollup(sum, 10s) always ~1 →
no large batches, at most 1 Helius dispatch per request → +25ms max.

**Connection pool** — pool wait happens before the timer starts.
A client timeout releases the connection → no 10s stall.

**Client backpressure** — consumers are internal APIs on a local network, not an indexer.

### Remaining hypotheses

**Transient spike on the node** — GC pause, snapshot, block processing peak → random slowness not reproducible with simple curl calls.

### Limitation — no `method` on `batchDuration`

`batchDuration` only tags `remote.name`. Impossible to correlate 10s spikes with
the RPC method at fault.

**Recommended fix**: add `method` as an attribute on `recordBatch` in `Instrumented.scala`
— the method is already available via `req.byID.get(id)` in `onFrame`.
