package lobster.circuitbreaker

import cats.effect.IO
import cats.syntax.all.*
import io.chrisdavenport.circuit.CircuitBreaker
import io.chrisdavenport.circuit.CircuitBreaker.default
import lobster.HttpRequest
import lobster.HttpResponse
import lobster.Remote
import lobster.circuitbreaker.CircuitBreakerRemote.OpenTheCircuit
import scala.concurrent.duration.*
import scala.concurrent.duration.FiniteDuration

/**
 * A remote that wraps the `apply` IO around a circuit breaker. It implements `healthCheck` based on the circuit breaker state.
 * @param guarded the remote to protect. The `apply` IO must fail in order to trigger the circuit breaker.
 * @param cb the circuit breaker to use
 */
class CircuitBreakerRemote(guarded: Remote, cb: CircuitBreaker[IO]) extends Remote {

  override def apply(req: HttpRequest): IO[HttpResponse] = cb
    .protect(guarded(req))
    .attempt
    .flatMap:
      case Left(OpenTheCircuit(capturedResponse)) => capturedResponse.pure
      case Left(e)                                => IO.raiseError(e)
      case Right(r)                               => r.pure

  override def healthCheck: IO[Boolean] = cb.state.map:
    case _: CircuitBreaker.Closed        => true
    case _: CircuitBreaker.Open          => false
    case _: CircuitBreaker.HalfOpen.type => true

}

object CircuitBreakerRemote {

  /**
   * Build a circuit breaker remote that will open the circuit either when the underlying guarded remote fails or when the condition of `config.openWhen` is met.
   * Guarded remote always keeps it's original behavior: it fails and error is propagated when it originally fails,
   * and in nominal case it won't fail even if the `openWith` predicate is met.
   *
   * @param guarded the remote to protect. If the `apply` fails, the circuit breaker will open.
   * @param config  the circuit breaker configuration
   * @return
   */
  def build(guarded: Remote, config: Config): IO[CircuitBreakerRemote] =
    val remote = config.openWhen.fold(guarded)(raiseWhen(guarded, _))
    build_(remote, config)

  /**
   *
   * @param openWhen a predicate to open the circuit breaker. The predicate is checked on the response of the guarded remote.
   */
  case class Config(
      maxFailures: Int,
      resetTimeout: FiniteDuration = 1.minute,
      maxResetTimeout: FiniteDuration = 10.seconds,
      backoff: FiniteDuration => FiniteDuration = identity,
      onOpen: IO[Unit] = IO.unit,
      onClosed: IO[Unit] = IO.unit,
      onHalfOpen: IO[Unit] = IO.unit,
      onRejected: IO[Unit] = IO.unit,
      // a predicate to open the circuit breaker. The predicate is checked on the response of the guarded remote.
      openWhen: Option[HttpResponse => Boolean] = None
  ) {
    def withOpenWhen(openWhen: HttpResponse => Boolean): Config =
      this.copy(openWhen = Some(openWhen))
  }

  private def build_(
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

  private def raiseWhen(guarded: Remote, predicate: HttpResponse => Boolean): Remote =
    new Remote {
      override def apply(req: HttpRequest): IO[HttpResponse] = guarded(req).flatMap:
        case r if predicate(r) => IO.raiseError(OpenTheCircuit(r))
        case r                 => IO.pure(r)
      override def healthCheck: IO[Boolean]                  = guarded.healthCheck
    }
}
