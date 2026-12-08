// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import java.time.Instant
import munit.FunSuite

class HealthAstTest extends FunSuite:

  private val t1 = Instant.parse("2026-12-07T12:00:00Z")
  private val t2 = Instant.parse("2026-12-07T12:00:10Z")

  test("Health enrichment is structurally monotonic and preserves existing facts") {
    val base     = Health.probe(up = true, Some(t1))
    val traffic  = TrafficSnapshot(10, 1, 2, 0, 20, 50)
    val enriched = base
      .withTraffic(traffic)
      .withBreaker(BreakerState.Closed)

    assertEquals(HealthPolicy.isAvailable(enriched), true)
    assertEquals(enriched.trafficSnapshots, List(traffic))
    assertEquals(enriched.breakerStates, List(BreakerState.Closed))

    val notReady = enriched.withProbe(up = false, Some(t2))
    assertEquals(HealthPolicy.isAvailable(notReady), false)
    assertEquals(notReady.trafficSnapshots, List(traffic))

    val opened = enriched.withBreaker(BreakerState.Open(t2))
    assertEquals(HealthPolicy.isAvailable(opened), false)
    assertEquals(opened.trafficSnapshots, List(traffic))

    // Nested breaker/traffic enrichment preserves child facts instead of overwriting them
    val nested = opened.withBreaker(BreakerState.Closed).withTraffic(TrafficSnapshot.empty)
    assertEquals(HealthPolicy.isAvailable(nested), false)
    assertEquals(nested.trafficSnapshots.size, 2)
  }

  test("HealthPolicy.select excludes degraded nodes and gracefully falls back when all breach soft thresholds") {
    val policy = RoutingHealthPolicy(
      maxErrorRate = 0.2,
      gracefulFallback = true
    )

    val okTraffic  = TrafficSnapshot(total = 10, errorCount = 0, throttleCount = 0, emptyCount = 0, 10, 20)
    val highErrors = TrafficSnapshot(total = 10, errorCount = 5, throttleCount = 0, emptyCount = 0, 10, 20)
    val hA         = Health.alwaysEnabled.withTraffic(okTraffic)
    val hB         = Health.alwaysEnabled.withTraffic(okTraffic)
    val hDegraded  = Health.alwaysEnabled.withTraffic(highErrors)
    val hOpen      = Health.alwaysEnabled.withBreaker(BreakerState.Open(t1))

    val selected = HealthPolicy.select(
      List(("A", hA), ("B", hB), ("C", hDegraded), ("D", hOpen)),
      policy
    )
    assertEquals(selected.toSet, Set("A", "B"))

    // When all hard-healthy nodes breach soft thresholds, graceful fallback keeps best hard-healthy ones.
    val allDegraded = List(
      ("A", Health.alwaysEnabled.withTraffic(highErrors)),
      ("B", Health.alwaysEnabled.withTraffic(highErrors)),
      ("D", hOpen)
    )
    assertEquals(HealthPolicy.select(allDegraded, policy).toSet, Set("A", "B"))
  }
