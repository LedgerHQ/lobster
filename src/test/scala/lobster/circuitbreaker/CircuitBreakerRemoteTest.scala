package lobster.circuitbreaker

import cats.effect.IO
import lobster.Fixtures.*
import lobster.HttpRequest
import lobster.HttpResponse

class CircuitBreakerRemoteTest extends munit.CatsEffectSuite {

  val retry3 = CircuitBreakerRemote.Config.default.copy(maxFailures = 3, onOpen = IO.println("󰺟"))

  test("circuit breaker handle healthy check") {
    val sickRemote = new RemoteMock(1, healthy = true):
      override def apply(req: HttpRequest): IO[HttpResponse] = IO.raiseError(new RuntimeException("failing!"))
    

    for {
      cb <- CircuitBreakerRemote.build(sickRemote, retry3)
      _  <- interceptMessageIO[RuntimeException]("failing!")(cb(someRequest))
      _  <- assertIO(cb.healthCheck, true)
      _  <- interceptMessageIO[RuntimeException]("failing!")(cb(someRequest))
      _  <- assertIO(cb.healthCheck, true)

      // after 3 failures, the circuit breaker is open on sick remote
      _ <- interceptMessageIO[RuntimeException]("failing!")(cb(someRequest))
      _ <- assertIO(cb.healthCheck, false)

    } yield ()
  }

  test("circuit breaker can open on predicate") {
    val healthyRemote = RemoteMock(1, healthy = true)

    for {
      cb <- CircuitBreakerRemote.build(healthyRemote, _ == R(1), retry3)
      _  <- assertIO(cb(someRequest), R(1))
      _  <- assertIO(cb.healthCheck, true)
      _  <- assertIO(cb(someRequest), R(1))
      _  <- assertIO(cb.healthCheck, true)

      // after 3 failures, the circuit breaker is open on sick remote
      _ <- assertIO(cb(someRequest), R(1))
      _ <- assertIO(cb.healthCheck, false)

    } yield ()
  }
}
