package lobster.circuitbreaker

import cats.effect.IO
import io.chrisdavenport.circuit.CircuitBreaker
import io.chrisdavenport.circuit.CircuitBreaker.default
import lobster.HttpRequest
import lobster.HttpResponse
import lobster.Remote

import scala.concurrent.duration.*
import scala.concurrent.duration.FiniteDuration
import cats.syntax.all.*
import lobster.circuitbreaker.CircuitBreakerRemote.OpenTheCircuit

/**
 * A remote that wraps the `apply` IO around a circuit breaker. It implements `healthCheck` based on the circuit breaker state.
 * @param guarded the remote to protect. The `apply` IO must fail in order to trigger the circuit breaker.
 * @param cb the circuit breaker to use
 */
class CircuitBreakerRemote(guarded: Remote, cb: CircuitBreaker[IO]) extends Remote {

  override def apply(req: HttpRequest): IO[HttpResponse] = cb.protect(guarded(req)).attempt.flatMap:
    case Left(OpenTheCircuit(capturedResponse)) => capturedResponse.pure
    case Left(e) => IO.raiseError(e)
    case Right(r) => r.pure

  override def healthCheck: IO[Boolean] = cb.state.map:
    case _: CircuitBreaker.Closed        => true
    case _: CircuitBreaker.Open          => false
    case _: CircuitBreaker.HalfOpen.type => true

}

object CircuitBreakerRemote {
  case class Config(
                     maxFailures: Int,
                     resetTimeout: FiniteDuration,
                     onOpen: IO[Unit],
                     onClosed: IO[Unit],
                     onHalfOpen: IO[Unit],
                     onRejected: IO[Unit],
                     backoff: FiniteDuration => FiniteDuration = identity,
                     maxResetTimeout: FiniteDuration = 10.seconds
                   )

  object Config:
    def default: Config =
      Config(
        maxFailures = 5,
        resetTimeout = 10.seconds,
        onOpen = IO.unit,
        onClosed = IO.unit,
        onHalfOpen = IO.unit,
        onRejected = IO.unit
      )

  def build(
             guarded: Remote,
             config: Config
           ): IO[CircuitBreakerRemote] =
    val cb = default(maxFailures = config.maxFailures, resetTimeout = config.resetTimeout)
      .withBackOff(config.backoff)
      .withMaxResetTimout(config.maxResetTimeout)
      .withOnOpen(config.onOpen)
      .withOnClosed(config.onClosed)
      .withOnHalfOpen(config.onHalfOpen)
      .withOnRejected(config.onRejected)
      .build

    cb.map(CircuitBreakerRemote(guarded, _))


  case class OpenTheCircuit(capture: HttpResponse) extends RuntimeException("Open the circuit!")

  /**
   * Build a circuit breaker remote that will open the circuit either when the underlying guarded remote fails or when the condition is met.
   * Guarded remote always keeps it's original behavior: it fails and error is propagated when it originally fails,
   * and in nominal case it won't fail even if the `openWith` predicate is met.
   *
   * @param guarded the remote to protect. If the `apply` fails, the circuit breaker will open.
   * @param config the circuit breaker configuration
   * @param openWhen a predicate to open the circuit breaker. The predicate is checked on the response of the guarded remote.
   * @return
   */
  def build(guarded: Remote, openWhen: HttpResponse => Boolean, config: Config): IO[CircuitBreakerRemote] =
    val conditionalRemote = new Remote {
      override def apply(req: HttpRequest): IO[HttpResponse] = guarded(req).flatMap:
        case r if openWhen(r) => IO.raiseError(OpenTheCircuit(r))
        case r => IO.pure(r)
      override def healthCheck: IO[Boolean] = guarded.healthCheck
    }
    build(conditionalRemote, config)

  def build(guarded: Remote): IO[CircuitBreakerRemote] = build(guarded, Config.default)
}