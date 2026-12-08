// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import java.time.Instant
import munit.FunSuite

class HealthAstTest extends FunSuite:

  private val t1 = Instant.parse("2026-12-07T12:00:00Z")
  private val t2 = Instant.parse("2026-12-07T12:00:10Z")
  private val t3 = Instant.parse("2026-12-07T12:00:20Z")

  private val nodeA = RemoteId("node-a")
  private val nodeB = RemoteId("node-b")
  private val nodeC = RemoteId("node-c")

  test("Health enrichment is structurally monotonic and preserves existing facts") {
    val base     = Health.probe(up = true, Some(t1))
    val traffic  = TrafficSnapshot(10, 1, 2, 0, 20, 50)
    val tip      = TipObs.singleHeight(nodeA, 1000L, t1)
    val enriched = base
      .withTraffic(traffic)
      .withBreaker(BreakerState.Closed)
      .withTip(tip)

    assertEquals(HealthPolicy.isAvailable(enriched), true)
    assertEquals(enriched.trafficSnapshots, List(traffic))
    assertEquals(enriched.breakerStates, List(BreakerState.Closed))
    assertEquals(enriched.mergedTip, Some(tip))

    val notReady = enriched.withProbe(up = false, Some(t2))
    assertEquals(HealthPolicy.isAvailable(notReady), false)
    assertEquals(notReady.trafficSnapshots, List(traffic))
    assertEquals(notReady.mergedTip, Some(tip))

    val opened = enriched.withBreaker(BreakerState.Open(t2))
    assertEquals(HealthPolicy.isAvailable(opened), false)
    assertEquals(opened.trafficSnapshots, List(traffic))

    // Nested breaker/traffic enrichment preserves child facts instead of overwriting them
    val nested = opened.withBreaker(BreakerState.Closed).withTraffic(TrafficSnapshot.empty)
    assertEquals(HealthPolicy.isAvailable(nested), false)
    assertEquals(nested.trafficSnapshots.size, 2)
  }

  test(
    "TipObs.Forest T1 -> T2 -> T3 merges via braid.join, flags Q1 conflict order-independently, and detects lost fork"
  ) {
    // T1: A and B agree on canonical chain (#100, sealed #95); C has a conflicting sealed #95.
    val a1 = TipObs
      .singleOpen(nodeA, "hA100", "hA99", 100L, t1)
      .merge(TipObs.singleSealed(nodeA, "sA95", "sA94", 95L))
    val b1 = TipObs
      .singleOpen(nodeB, "hA100", "hA99", 100L, t1)
      .merge(TipObs.singleSealed(nodeB, "sA95", "sA94", 95L))
    val c1 = TipObs
      .singleOpen(nodeC, "hC100", "hC99", 100L, t1)
      .merge(TipObs.singleSealed(nodeC, "sC95", "sC94", 95L))

    // Even when wrong-chain C is merged FIRST, quorum-backed sealed consensus flags C, not A/B.
    val merged1 = c1.merge(a1).merge(b1)
    val status1 = merged1.statusByRemote(minCorroboration = 2)

    assertEquals(merged1.referenceHeight(minCorroboration = 2), Some(100L))
    assertEquals(merged1.conflictingRemotes(minCorroboration = 2), Set(nodeC))
    assertEquals(status1(nodeA).hasConflict, false)
    assertEquals(status1(nodeB).hasConflict, false)
    assertEquals(status1(nodeC).hasConflict, true)

    // Sealed-only conflict (no open witness on C) is still hard-excluded by HealthPolicy.select.
    val sealedOnlyC        = Health.alwaysEnabled.withTip(TipObs.singleSealed(nodeC, "sC95", "sC94", 95L))
    val selectedSealedOnly = HealthPolicy.select(
      List(
        ("A", Health.alwaysEnabled.withTip(a1)),
        ("B", Health.alwaysEnabled.withTip(b1)),
        ("C", sealedOnlyC)
      ),
      RoutingHealthPolicy(minCorroboration = 2, gracefulFallback = false)
    )
    assertEquals(selectedSealedOnly.toSet, Set("A", "B"))

    // T2: A & B advance to #101; minority fork C claims #102 without conflicting sealed height.
    // Corroborated reference tip must stay at #101 (minCorroboration = 2), not be pulled to #102 by C.
    val a2 = a1.merge(TipObs.singleOpen(nodeA, "hA101", "hA100", 101L, t2))
    val b2 = b1.merge(TipObs.singleOpen(nodeB, "hA101", "hA100", 101L, t2))
    val c2 = TipObs
      .singleOpen(nodeC, "hC100", "hC99", 100L, t1)
      .merge(TipObs.singleOpen(nodeC, "hC101", "hC100", 101L, t2))
      .merge(TipObs.singleOpen(nodeC, "hC102", "hC101", 102L, t2))

    val merged2 = a2.merge(b2).merge(c2)
    val status2 = merged2.statusByRemote(minCorroboration = 2)
    assertEquals(merged2.referenceHeight(minCorroboration = 2), Some(101L))
    assertEquals(status2(nodeA).lag, 0L)
    assertEquals(status2(nodeB).lag, 0L)

    // T3: Finality reaches #100 on canonical chain; C's #100 fork is retired by Settle.
    val cStuckAt100 = TipObs.singleOpen(nodeC, "hC100", "hC99", 100L, t3)
    val a3          = a2.merge(TipObs.singleSealed(nodeA, "hA100", "hA99", 100L))
    val b3          = b2.merge(TipObs.singleSealed(nodeB, "hA100", "hA99", 100L))

    val status3 = a3.merge(b3).merge(cStuckAt100).statusByRemote(minCorroboration = 2)
    assertEquals(status3(nodeC).isOnLostFork, true)
    assertEquals(status3(nodeA).isOnLostFork, false)

    // Rogue outlier at 1,000,000 cannot pull referenceHeight ahead when honest peers are at 100 and 101.
    val sparseRogue = TipObs
      .singleOpen(nodeA, "h100", "h99", 100L, t1)
      .merge(TipObs.singleOpen(nodeB, "h101", "h100", 101L, t1))
      .merge(TipObs.singleOpen(nodeC, "hRogue", "hRogueParent", 1_000_000L, t1))
    assertEquals(sparseRogue.referenceHeight(minCorroboration = 2), Some(101L))
  }

  test("TipObs.Forest.bounded cuts old heights under sparse polling") {
    val obs = TipObs
      .singleOpen(nodeA, "h100", "h99", 100L, t1)
      .merge(TipObs.singleOpen(nodeA, "h150", "h149", 150L, t2))
      .merge(TipObs.singleOpen(nodeA, "h200", "h199", 200L, t3))
      .bounded(window = 20L)

    assertEquals(obs.braid.openZone.lowestHeight, Some(200L))
    assertEquals(obs.braid.openZone.highestHeight, Some(200L))
  }

  test("TipObs.Height resists lying outliers via minCorroboration on sparse slots") {
    val merged = TipObs
      .singleHeight(nodeA, 300_005L, t1)
      .merge(TipObs.singleHeight(nodeB, 300_002L, t1))
      .merge(TipObs.singleHeight(nodeC, 999_999L, t1)) // lying outlier

    assertEquals(merged.referenceHeight(minCorroboration = 2), Some(300_005L))

    val withLagging = TipObs
      .singleHeight(nodeA, 300_005L, t1)
      .merge(TipObs.singleHeight(nodeB, 300_002L, t1))
      .merge(TipObs.singleHeight(nodeC, 299_900L, t1))

    val statuses = withLagging.statusByRemote(minCorroboration = 2)
    assertEquals(withLagging.referenceHeight(minCorroboration = 2), Some(300_002L))
    assertEquals(statuses(nodeA).lag, 0L)
    assertEquals(statuses(nodeB).lag, 0L)
    assertEquals(statuses(nodeC).lag, 102L)
  }

  test(
    "HealthPolicy.select excludes lagging/conflicting nodes and gracefully falls back when all breach soft thresholds"
  ) {
    val policy = RoutingHealthPolicy(
      maxErrorRate = 0.2,
      maxLag = Some(2L),
      minCorroboration = 2,
      gracefulFallback = true
    )

    val hA = Health.alwaysEnabled
      .withTip(TipObs.singleOpen(nodeA, "h100", "h99", 100L, t1))

    val hB = Health.alwaysEnabled
      .withTip(TipObs.singleOpen(nodeB, "h100", "h99", 100L, t1))

    val hLagging = Health.alwaysEnabled
      .withTip(TipObs.singleOpen(nodeC, "h90", "h89", 90L, t1))

    val selected = HealthPolicy.select(
      List(("A", hA), ("B", hB), ("C", hLagging)),
      policy
    )
    assertEquals(selected.toSet, Set("A", "B"))

    // When all hard-healthy nodes breach soft thresholds (e.g. high error rate everywhere), graceful fallback keeps best.
    val highErrors  = TrafficSnapshot(total = 10, errorCount = 5, throttleCount = 0, emptyCount = 0, 10, 20)
    val allDegraded = List(
      ("A", hA.withTraffic(highErrors)),
      ("B", hB.withTraffic(highErrors))
    )
    assertEquals(HealthPolicy.select(allDegraded, policy).toSet, Set("A", "B"))
  }
