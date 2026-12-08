// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.Clock
import cats.effect.IO
import cats.effect.Ref
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.Signal
import fs2.concurrent.SignallingRef
import java.time.Instant
import scala.concurrent.duration.*

final case class CircuitBreakerConfig(
    failureThresholdCount: Int = 5,
    halfOpenAfter: FiniteDuration = 15.seconds
)

final case class PassiveHealthConfig(
    windowSize: Int = 100,
    windowTtl: FiniteDuration = 60.seconds,
    circuitBreaker: Option[CircuitBreakerConfig] = Some(CircuitBreakerConfig())
)

private enum Outcome:
  case Success(latencyMs: Long)
  case UpstreamError(latencyMs: Long)
  case Throttled(latencyMs: Long)
  case Empty(latencyMs: Long)

private final case class TimedOutcome(outcome: Outcome, recordedAt: Instant)

private final case class PassiveWindowState(
    samples: Vector[TimedOutcome],
    consecutiveFailures: Int,
    breaker: BreakerState
):
  def snapshotAt(now: Instant, ttl: FiniteDuration): TrafficSnapshot =
    val cutoff = now.minusMillis(ttl.toMillis)
    val active = samples.collect { case TimedOutcome(o, at) if !at.isBefore(cutoff) => o }
    if active.isEmpty then TrafficSnapshot.empty
    else
      val total     = active.size.toLong
      val errors    = active.count(_.isInstanceOf[Outcome.UpstreamError]).toLong
      val throttles = active.count(_.isInstanceOf[Outcome.Throttled]).toLong
      val empties   = active.count(_.isInstanceOf[Outcome.Empty]).toLong
      val latencies = active.map {
        case Outcome.Success(ms)       => ms
        case Outcome.UpstreamError(ms) => ms
        case Outcome.Throttled(ms)     => ms
        case Outcome.Empty(ms)         => ms
      }.sorted
      val p50 = latencies(((latencies.size - 1) * 50) / 100)
      val p90 = latencies(((latencies.size - 1) * 90) / 100)
      TrafficSnapshot(total, errors, throttles, empties, p50, p90)

  def effectiveBreakerAt(now: Instant, cb: CircuitBreakerConfig): BreakerState =
    breaker match
      case BreakerState.Open(openedAt) if !now.isBefore(openedAt.plusMillis(cb.halfOpenAfter.toMillis)) =>
        BreakerState.HalfOpen
      case other => other

/**
 * Observer [[Remote]] that records passive traffic metrics (5xx/transport errors, HTTP 429s,
 * empty results, latency quantiles) with time-bounded expiry and runs an optional fast-fail
 * circuit breaker, monotonically enriching the wrapped child's [[Health]] AST without altering
 * its transport.
 */
class PassiveHealthRemote private (
    child: Remote,
    config: PassiveHealthConfig,
    stateRef: SignallingRef[IO, PassiveWindowState]
) extends Remote:

  private def enrich(base: Health, st: PassiveWindowState, now: Instant): Health =
    val withTraffic = base.withTraffic(st.snapshotAt(now, config.windowTtl))
    config.circuitBreaker match
      case Some(cb) => withTraffic.withBreaker(st.effectiveBreakerAt(now, cb))
      case None     => withTraffic

  override val healthCheck: Check = new Signal[IO, Health]:
    override def get: IO[Health] =
      (child.healthCheck.get, stateRef.get, Clock[IO].realTimeInstant).mapN(enrich)

    override def discrete: Stream[IO, Health] =
      (child.healthCheck, stateRef).mapN((_, _)).discrete.evalMap { case (base, st) =>
        Clock[IO].realTimeInstant.map(enrich(base, st, _))
      }

    override def continuous: Stream[IO, Health] =
      Stream.repeatEval(get)

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(allowRequest)
      .flatMap:
        case false => Remote.unavailable(req.body.parsed)
        case true  => observeStream(req)

  private def allowRequest: IO[Boolean] =
    config.circuitBreaker match
      case None     => IO.pure(true)
      case Some(cb) =>
        for
          now     <- Clock[IO].realTimeInstant
          allowed <- stateRef.modify: st =>
            st.breaker match
              case BreakerState.Closed | BreakerState.HalfOpen => (st, true)
              case BreakerState.Open(openedAt)                 =>
                val reopenAt = openedAt.plusMillis(cb.halfOpenAfter.toMillis)
                if !now.isBefore(reopenAt) then (st.copy(breaker = BreakerState.HalfOpen), true)
                else (st, false)
        yield allowed

  private def observeStream(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(Clock[IO].monotonic)
      .flatMap: start =>
        Stream
          .eval(Ref.of[IO, Option[Outcome]](None))
          .flatMap: outcomeRef =>
            child(req)
              .evalTap:
                case _: ResponseFrame.BodyEnd =>
                  recordOutcome(start, outcomeRef, Outcome.Success(_))
                case ResponseFrame.ErrorBodyEnd(_, _, err) =>
                  err.source match
                    case ErrorSource.UpstreamHttp(429, _) =>
                      recordOutcome(start, outcomeRef, Outcome.Throttled(_))
                    case ErrorSource.UpstreamHttp(status, _) if status >= 500 =>
                      recordOutcome(start, outcomeRef, Outcome.UpstreamError(_))
                    case _: ErrorSource.Transport =>
                      recordOutcome(start, outcomeRef, Outcome.UpstreamError(_))
                    case ErrorSource.EmptyResult =>
                      recordOutcome(start, outcomeRef, Outcome.Empty(_))
                    case ErrorSource.Node | ErrorSource.Policy | _: ErrorSource.Lobster | _: ErrorSource.UpstreamHttp =>
                      recordOutcome(start, outcomeRef, Outcome.Success(_))
                case _ => IO.unit
              .onFinalizeCase:
                case cats.effect.Resource.ExitCase.Errored(_) =>
                  for
                    end <- Clock[IO].monotonic
                    _   <- pushOutcome(Outcome.UpstreamError((end - start).toMillis))
                  yield ()
                case _ => IO.unit

  private def recordOutcome(
      start: FiniteDuration,
      outcomeRef: Ref[IO, Option[Outcome]],
      build: Long => Outcome
  ): IO[Unit] =
    for
      end <- Clock[IO].monotonic
      out = build((end - start).toMillis)
      _ <- outcomeRef.set(Some(out))
      _ <- pushOutcome(out)
    yield ()

  private def pushOutcome(outcome: Outcome): IO[Unit] =
    for
      now <- Clock[IO].realTimeInstant
      _   <- stateRef.update(st => PassiveHealthRemote.transition(st, outcome, now, config))
    yield ()

  override def dependencies: Map[String, Remote] = Map("Observed" -> child)

object PassiveHealthRemote:

  def make(child: Remote, config: PassiveHealthConfig = PassiveHealthConfig()): IO[PassiveHealthRemote] =
    SignallingRef
      .of[IO, PassiveWindowState](PassiveWindowState(Vector.empty, 0, BreakerState.Closed))
      .map(new PassiveHealthRemote(child, config, _))

  private[remotes] def transition(
      st: PassiveWindowState,
      outcome: Outcome,
      now: Instant,
      config: PassiveHealthConfig
  ): PassiveWindowState =
    val cutoff   = now.minusMillis(config.windowTtl.toMillis)
    val appended = st.samples.filterNot(_.recordedAt.isBefore(cutoff)) :+ TimedOutcome(outcome, now)
    val trimmed  =
      if appended.size > config.windowSize then appended.drop(appended.size - config.windowSize) else appended

    val (nextFailures, nextBreaker) = config.circuitBreaker match
      case None     => (0, BreakerState.Closed)
      case Some(cb) =>
        outcome match
          case _: Outcome.UpstreamError =>
            val failures = st.consecutiveFailures + 1
            val breaker  =
              if st.breaker == BreakerState.HalfOpen || failures >= cb.failureThresholdCount then BreakerState.Open(now)
              else st.breaker
            (failures, breaker)
          case _ =>
            (0, BreakerState.Closed)

    PassiveWindowState(trimmed, nextFailures, nextBreaker)
