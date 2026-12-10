// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import lobster.*
import lobster.Fixtures.*

class LoadBalancerTest extends munit.CatsEffectSuite {

  private val R1 = CompletedResponse.simpleMock(1)
  private val R2 = CompletedResponse.simpleMock(2)
  private val R3 = CompletedResponse.simpleMock(3)

  test("works with a single remote") {
    val r1 = RemoteMock(1, healthy = true)
    for {
      weightedLB <- LoadBalancer.weightedRoundRobin(Map(r1 -> 3))
      results    <- RemoteClient(weightedLB).process(someRequest).replicateA(60)
      _ = assertEquals(results.groupBy(identity).view.mapValues(_.size).toMap, Map(R1 -> 60))
    } yield ()
  }

  test("works with a 3 remotes") {
    val r1 = RemoteMock(1, healthy = true)
    val r2 = RemoteMock(2, healthy = true)
    val r3 = RemoteMock(3, healthy = true)
    for {
      weightedLB <- LoadBalancer.weightedRoundRobin(Map(r1 -> 1, r2 -> 2, r3 -> 3))
      results    <- RemoteClient(weightedLB).process(someRequest).replicateA(60)
      stats = results.groupBy(identity).view.mapValues(_.size).toMap
      _     = assertEquals(stats, Map(R1 -> 10, R2 -> 20, R3 -> 30))
    } yield ()
  }

  test("works with a 3 remotes, 1 of them is unhealthy") {
    val r1 = RemoteMock(1, healthy = true)
    val r2 = RemoteMock(2, healthy = false)
    val r3 = RemoteMock(3, healthy = true)
    for {
      weightedLB <- LoadBalancer.weightedRoundRobin(Map(r1 -> 1, r2 -> 2, r3 -> 3))
      results    <- RemoteClient(weightedLB).process(someRequest).replicateA(40)
      stats = results.groupBy(identity).view.mapValues(_.size).toMap
      _     = assertEquals(stats, Map(R1 -> 10, R3 -> 30))
    } yield ()
  }

  test("when no remote responds, returns error frames") {
    val r1 = RemoteMock(1, healthy = false)
    val r2 = RemoteMock(2, healthy = false)
    val r3 = RemoteMock(3, healthy = false)
    for {
      weightedLB <- LoadBalancer.weightedRoundRobin(Map(r1 -> 1, r2 -> 2, r3 -> 3))
      results    <- RemoteClient(weightedLB).process(someRequest).replicateA(60)
      _ = assert(results.forall(_.body.nonEmpty))
    } yield ()
  }

  test("weights are normalized") {
    val r1 = RemoteMock(1, healthy = true)
    val r2 = RemoteMock(2, healthy = true)
    for {
      weightedLB <- LoadBalancer.weightedRoundRobin(Map(r1 -> Int.MaxValue, r2 -> Int.MaxValue))
      results    <- RemoteClient(weightedLB).process(someRequest).replicateA(60)
      stats = results.groupBy(identity).view.mapValues(_.size).toMap
      _     = assertEquals(stats, Map(R1 -> 30, R2 -> 30))
    } yield ()
  }
}
