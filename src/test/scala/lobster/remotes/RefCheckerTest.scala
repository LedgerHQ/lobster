package lobster.remotes

import cats.effect.IO
import cats.effect.Ref
import cats.syntax.all.*
import lobster.*
import lobster.Fixtures.R
import scala.concurrent.duration.*

class RefCheckerTest extends munit.CatsEffectSuite {

  private val cachedRemote: Remote = new Remote:
    override def apply(req: HttpRequest) = R(1).pure
    val counter                          = Ref.unsafe[IO, Int](0)
    override def healthCheck             = counter.getAndUpdate(i => (i + 1) % 2).map(_ == 0)

  test("the healthcheck is updated periodically") {
    RefChecker
      .periodicHealthCheck(cachedRemote, 1.millis)
      .use: checker =>
        for {
          sampling <- checker.healthCheck.delayBy(1.millis).replicateA(10)
          _ = assert(sampling.contains(true), sampling)
          _ = assert(sampling.contains(false), sampling)
        } yield ()
  }

  test("the healthcheck result is cached") {
    RefChecker
      .periodicHealthCheck(cachedRemote, 1.second)
      .use: checker =>
        for {
          sampling <- checker.healthCheck.delayBy(1.millis).replicateA(100)
          _ = assertEquals(sampling.toSet.size, 1, sampling)
        } yield ()
  }
}
