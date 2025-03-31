package lobster.remotes

import lobster.*
import lobster.Fixtures.*
import lobster.remotes.LoadBalancerTest.statistics

class LoadBalancerTest extends munit.CatsEffectSuite {

  test("works with a single remote") {
    val r1 = RemoteMock(1, healthy = true)
    for {
      weightedLB <- LoadBalancer(Map(r1 -> 3))
      statistics <- weightedLB(someRequest).replicateA(60).map(statistics)
      _ = assertEquals(statistics, Map(R(1) -> 60))
    } yield ()
  }

  test("works with a 3 remotes") {
    val r1 = RemoteMock(1, healthy = true)
    val r2 = RemoteMock(2, healthy = true)
    val r3 = RemoteMock(3, healthy = true)
    for {
      weightedLB <- LoadBalancer(Map(r1 -> 1, r2 -> 2, r3 -> 3))
      statistics <- weightedLB(someRequest).replicateA(60).map(statistics)
      _ = assertEquals(statistics, Map(R(1) -> 10, R(2) -> 20, R(3) -> 30))
    } yield ()
  }

  test("works with a 3 remotes, 1 of them is unhealthy") {
    val r1 = RemoteMock(1, healthy = true)
    val r2 = RemoteMock(2, healthy = false)
    val r3 = RemoteMock(3, healthy = true)
    for {
      weightedLB <- LoadBalancer(Map(r1 -> 1, r2 -> 2, r3 -> 3))
      expected = List(R(1), R(3), R(3), R(3))
      statistics <- weightedLB(someRequest).replicateA(40).map(statistics)
      _ = assertEquals(statistics, Map(R(1) -> 10, R(3) -> 30))
    } yield ()
  }

  test("when no remote responds") {
    val r1 = RemoteMock(1, healthy = false)
    val r2 = RemoteMock(2, healthy = false)
    val r3 = RemoteMock(3, healthy = false)
    for {
      weightedLB <- LoadBalancer(Map(r1 -> 1, r2 -> 2, r3 -> 3))
      expected = Error.NoRemoteAvailable
      _ <- assertIO(weightedLB(someRequest).replicateA(60), List.fill(60)(expected))
    } yield ()

  }

  test("weights are normalized") {
    val r1 = RemoteMock(1, healthy = true)
    val r2 = RemoteMock(2, healthy = true)
    for {
      weightedLB <- LoadBalancer(Map(r1 -> Int.MaxValue, r2 -> Int.MaxValue))
      statistics <- weightedLB(someRequest).replicateA(60).map(statistics)
      _ = assertEquals(statistics, Map(R(1) -> 30, R(2) -> 30))
    } yield ()
  }
}

object LoadBalancerTest {
  def statistics(responses: List[Response]): Map[R, Int] =
    responses.groupBy(identity).view.mapValues(_.size).toMap.asInstanceOf[Map[R, Int]]
}
