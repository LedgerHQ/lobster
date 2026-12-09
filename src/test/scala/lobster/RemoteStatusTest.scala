// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import java.time.Instant
import munit.FunSuite

class RemoteStatusTest extends FunSuite:

  private val t1 = Instant.parse("2026-12-07T12:00:00Z")
  private val t2 = Instant.parse("2026-12-07T12:00:10Z")

  test("RemoteStatus enrichment is structurally monotonic and Check.isUp interprets liveness and breaker") {
    val base     = RemoteStatus.probe(up = true, Some(t1))
    val traffic  = TrafficSnapshot(10, 1, 2, 20, 50)
    val enriched = base
      .withTraffic(traffic)
      .withBreaker(BreakerState.Closed)

    assertEquals(Check.isUp(enriched), true)
    assertEquals(enriched.trafficSnapshots, List(traffic))
    assertEquals(enriched.breakerStates, List(BreakerState.Closed))

    val notReady = enriched.withProbe(up = false, Some(t2))
    assertEquals(Check.isUp(notReady), false)
    assertEquals(notReady.trafficSnapshots, List(traffic))

    val opened = enriched.withBreaker(BreakerState.Open(t2))
    assertEquals(Check.isUp(opened), false)
    assertEquals(opened.trafficSnapshots, List(traffic))

    // Nested breaker/traffic enrichment preserves child facts instead of overwriting them
    val nested = opened.withBreaker(BreakerState.Closed).withTraffic(TrafficSnapshot.empty)
    assertEquals(Check.isUp(nested), false)
    assertEquals(nested.trafficSnapshots.size, 2)
  }

  test("RemoteStatus || and && simplify neutral elements and flatten nested composites") {
    val a = RemoteStatus.probe(up = true, Some(t1))
    val b = RemoteStatus.probe(up = false, Some(t2))
    val c = RemoteStatus.Named("c", a)

    // Neutral elements
    assertEquals(RemoteStatus.alwaysDisabled || a, a)
    assertEquals(a || RemoteStatus.alwaysDisabled, a)
    assertEquals(RemoteStatus.alwaysEnabled && a, a)
    assertEquals(a && RemoteStatus.alwaysEnabled, a)

    // Non-bare leaves (with traffic or breaker) are NOT dropped as neutral
    val withTraffic = RemoteStatus.alwaysEnabled.withTraffic(TrafficSnapshot.empty)
    assertEquals(withTraffic && a, RemoteStatus.All(List(withTraffic, a)))

    // Flattening
    assertEquals((a || b) || c, RemoteStatus.Any(List(a, b, c)))
    assertEquals(a || (b || c), RemoteStatus.Any(List(a, b, c)))
    assertEquals((a && b) && c, RemoteStatus.All(List(a, b, c)))
    assertEquals(a && (b && c), RemoteStatus.All(List(a, b, c)))
  }
