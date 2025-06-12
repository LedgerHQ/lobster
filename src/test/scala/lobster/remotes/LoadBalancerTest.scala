package lobster.remotes

import cats.effect.IO
import cats.syntax.all.*
import lobster.*
import lobster.Fixtures.*
import lobster.remotes.LoadBalancerTest.statistics
import scala.collection.immutable.HashSet

class LoadBalancerTest extends munit.CatsEffectSuite {

  def assertResponse(obtained: Option[HttpResponse], expected: Option[HttpResponse]): IO[Unit] = {
    (obtained, expected) match
      case (None, None)           => IO.unit
      case (None, Some(_))        => IO(fail("Expected a response but got None"))
      case (Some(response), None) => IO(fail(s"Expected None but got a response: $response"))
      case (Some(obtained), Some(expected)) =>
        assertEquals(obtained.statusCode, expected.statusCode)
        for
          obtained <- obtained.body.compile.to(HashSet)
          expected <- expected.body.compile.to(HashSet)
        yield assertEquals(obtained, expected)

  }

  private val R1 = CompletedResponse.simpleMock(1).some
  private val R2 = CompletedResponse.simpleMock(2).some
  private val R3 = CompletedResponse.simpleMock(3).some

  test("works with a single remote") {
    val r1 = RemoteMock(1, healthy = true)
    for {
      weightedLB <- LoadBalancer(Map(r1 -> 3))
      statistics <- weightedLB(someRequest).value.replicateA(60).flatMap(statistics)
      _ = assertEquals(statistics, Map(R1.map(_.copy(backendNames = Set(r1.uri))) -> 60))
    } yield ()
  }

  test("works with a 3 remotes") {
    val r1 = RemoteMock(1, healthy = true)
    val r2 = RemoteMock(2, healthy = true)
    val r3 = RemoteMock(3, healthy = true)
    for {
      weightedLB <- LoadBalancer(Map(r1 -> 1, r2 -> 2, r3 -> 3))
      statistics <- weightedLB(someRequest).value.replicateA(60).flatMap(statistics)
      _ = assertEquals(
        statistics,
        Map(
          R1.map(_.copy(backendNames = Set(r1.uri))) -> 10,
          R2.map(_.copy(backendNames = Set(r2.uri))) -> 20,
          R3.map(_.copy(backendNames = Set(r3.uri))) -> 30
        )
      )
    } yield ()
  }

  test("works with a 3 remotes, 1 of them is unhealthy") {
    val r1 = RemoteMock(1, healthy = true)
    val r2 = RemoteMock(2, healthy = false)
    val r3 = RemoteMock(3, healthy = true)
    for {
      weightedLB <- LoadBalancer(Map(r1 -> 1, r2 -> 2, r3 -> 3))
      statistics <- weightedLB(someRequest).value.replicateA(40).flatMap(statistics)
      _ = assertEquals(
        statistics,
        Map(R1.map(_.copy(backendNames = Set(r1.uri))) -> 10, R3.map(_.copy(backendNames = Set(r3.uri))) -> 30)
      )
    } yield ()
  }

  test("when no remote responds") {
    val r1 = RemoteMock(1, healthy = false)
    val r2 = RemoteMock(2, healthy = false)
    val r3 = RemoteMock(3, healthy = false)
    for {
      weightedLB <- LoadBalancer(Map(r1 -> 1, r2 -> 2, r3 -> 3))
      _          <- assertIO(weightedLB(someRequest).value.replicateA(60), List.fill(60)(None))
    } yield ()

  }

  test("weights are normalized") {
    val r1 = RemoteMock(1, healthy = true)
    val r2 = RemoteMock(2, healthy = true)
    for {
      weightedLB <- LoadBalancer(Map(r1 -> Int.MaxValue, r2 -> Int.MaxValue))
      statistics <- weightedLB(someRequest).value.replicateA(60).flatMap(statistics)
      _ = assertEquals(
        statistics,
        Map(R1.map(_.copy(backendNames = Set(r1.uri))) -> 30, R2.map(_.copy(backendNames = Set(r2.uri))) -> 30)
      )
    } yield ()
  }
}

object LoadBalancerTest {
  def statistics(responses: List[Option[HttpResponse]]): IO[Map[Option[CompletedResponse], Int]] =
    val compiled = responses.traverse(opt => opt.traverse(CompletedResponse.fromHttpResponse))
    compiled.map(_.groupBy(identity).view.mapValues(_.size).toMap)
}
