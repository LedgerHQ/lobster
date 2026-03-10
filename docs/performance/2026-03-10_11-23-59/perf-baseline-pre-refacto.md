# Performance Baseline — Pre-Refacto

**Date:** 2026-03-10  
**Machine:** MacBook Pro M1 Max, 32 GB RAM (Cyril)  
**Running during test:** Cursor + OrbStack only  
**Test duration:** ~15 min total (3 × 5 min runs)  
**Tool:** [Grafana k6](https://k6.io/)

---

## Test Configuration

```
Scenario:   constant_load (constant-arrival-rate)
Target:     50 iterations/s for 300 s (1 stage, flat)
VUs:        500 pre-allocated max
Timeout:    30 s per request
Threshold:  checks rate == 100 %
```

**Endpoint tested:** `POST /` — `eth_getLogs` JSON-RPC call (heavy response payload).  
**Test script:** `src/test/resources/k6/load.js`

Three backend configurations were tested back-to-back:

| Run | Scenario | Start (UTC) |
|-----|----------|-------------|
| 1 | `backend-healthy` | 10:23:59 |
| 2 | `backend-unhealthy` | ~10:29:30 |
| 3 | `backend-rpc-error` | ~10:35:00 |

---

## HTTP Results Summary

| Metric | backend-healthy | backend-unhealthy | backend-rpc-error |
|--------|----------------|-------------------|-------------------|
| Total requests | 14,999 | 14,999 | 14,999 |
| Actual throughput | 50.0 req/s | 50.0 req/s | 50.0 req/s |
| Target throughput | 50 req/s | 50 req/s | 50 req/s |
| **Dropped iterations** | **0** | **0** | **0** |
| HTTP failures | 0 (0.00 %) | 0 (0.00 %) | 0 (0.00 %) |
| Checks passed | 100.00 % | 100.00 % | 100.00 % |
| Data received | 16 GB @ 54 MB/s | 16 GB @ 54 MB/s | 16 GB @ 54 MB/s |
| Data sent | 3.6 MB @ 12 kB/s | 3.6 MB @ 12 kB/s | 3.6 MB @ 12 kB/s |

> **Note:** The 50 req/s target was met exactly across all three runs with zero dropped iterations. At any point in time only 1–8 VUs were in flight, well within the 500 VU cap.

---

## Latency Distribution

| Percentile | backend-healthy | backend-unhealthy | backend-rpc-error |
|-----------|----------------|-------------------|-------------------|
| Min | 17.51 ms | 17.34 ms | 19.55 ms |
| Median (p50) | 18.69 ms | 18.64 ms | 20.62 ms |
| Average | 19.55 ms | 19.25 ms | 21.38 ms |
| p90 | 21.04 ms | 20.75 ms | 24.18 ms |
| p95 | 21.59 ms | 21.19 ms | 25.27 ms |
| Max | 290.79 ms | 105.29 ms | 90.71 ms |

The latency profile is very low and consistent across the healthy and unhealthy scenarios (p50 ≈ **18.7 ms**, p95 ≈ **21 ms**). The `backend-rpc-error` scenario is slightly slower (+~2 ms at p50/p95), but still in the same order of magnitude.

---

## JVM Metrics

Collected via `jvm-metrics.csv` at ~500 ms intervals throughout each run.

### Heap Memory (MB, max = 2048 MB)

| Metric | backend-healthy | backend-unhealthy | backend-rpc-error |
|--------|----------------|-------------------|-------------------|
| Heap used — min | 96 MB | 111 MB | 175 MB |
| Heap used — avg | 406 MB | 348 MB | 585 MB |
| Heap used — max | 876 MB | 740 MB | 945 MB |
| Heap committed — max | 917 MB | 866 MB | 980 MB |
| Non-heap used — max | 93 MB | 95 MB | 96 MB |

The JVM heap peaked at ~945 MB in the worst case (≈ 46 % of the 2,048 MB limit), leaving substantial headroom. No run came close to saturating the configured ceiling.

### Threads

| | backend-healthy | backend-unhealthy | backend-rpc-error |
|-|----------------|-------------------|-------------------|
| Thread count — min | 29 | 51 | 46 |
| Thread count — max | **1,034** | **1,023** | **1,023** |

Thread counts still peak near 1,000, consistent with the previous baseline. However, because latency is so low (≈ 20 ms), the actually-active VU count stays in single digits throughout the runs, so thread churn rather than sustained concurrency drives this peak.

### Garbage Collection

| | backend-healthy | backend-unhealthy | backend-rpc-error |
|-|----------------|-------------------|-------------------|
| GC events (Δ over run) | 2,849 | 3,962 | 1,724 |
| GC pause time (Δ ms) | 4,051 ms | 5,346 ms | 3,512 ms |

GC activity is broadly similar across scenarios (~4 s of accumulated pause per 5-min run). The `backend-unhealthy` run showed slightly more GC events and pause time than the others.

### CPU Load

| | backend-healthy | backend-unhealthy | backend-rpc-error |
|-|----------------|-------------------|-------------------|
| CPU% — min (active) | 26.8 % | 15.4 % | 10.2 % |
| CPU% — avg (active) | 33.5 % | 33.3 % | 34.2 % |
| CPU% — max | 56.2 % | 51.4 % | 57.5 % |

CPU utilisation is moderate and stable, averaging ~33–34 % with peaks under 60 %. No CPU saturation was observed.

---

## Key Observations

1. **Target throughput (50 req/s) fully achieved.** Zero dropped iterations across all three runs, with at most 8 VUs in flight simultaneously. The server is not the bottleneck at this load level.

2. **Latency is uniformly low (~20 ms p50).** All three backend scenarios complete requests in under 25 ms at p95, confirming fast end-to-end processing at 50 req/s.

3. **JVM heap stays well below the ceiling.** Peak heap of ~945 MB is less than half the 2,048 MB limit. No GC-induced saturation was observed.

4. **Thread count still peaks near 1,000** despite single-digit active VU counts. This suggests an eager thread pool initialisation pattern rather than sustained thread pressure — worth tracking but not a bottleneck at this load.

5. **`backend-rpc-error` shows marginally higher latency (+~2 ms) and heap usage.** The difference is small compared to the previous baseline, where error paths caused 2× more GC pause time. The error path allocation concern is reduced but not eliminated.

---

## Baseline Numbers to Beat Post-Refacto

| KPI | Baseline |
|-----|---------|
| Target throughput achieved | 50 req/s (100 %) |
| Drop rate | 0 % |
| p50 latency | ~19–21 ms |
| p95 latency | ~21–25 ms |
| Peak heap | ~945 MB (46 % of 2,048 MB ceiling) |
| Peak thread count | ~1,034 |
| GC pause time per 5 min run | 3,512 – 5,346 ms |
