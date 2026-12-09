// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.Clock
import cats.effect.IO
import cats.effect.Ref
import cats.effect.ResourceIO
import cats.syntax.all.*
import fs2.Stream
import scala.concurrent.duration.*

final case class ObserverConfig(
    windowTtl: FiniteDuration = 60.seconds,
    bucketCount: Int = 60,
    refreshInterval: FiniteDuration = 250.millis
)

private final case class RequestObservation(ttfbNanos: Option[Long], outcome: TrafficOutcome)

/**
 * Purely passive [[Remote]] wrapper that observes traffic metrics (5xx/transport errors, HTTP 429s,
 * TTFB latency quantiles) over a sliding time window and monotonically enriches the wrapped child's
 * [[RemoteStatus]] AST. It never blocks, alters, or rejects requests.
 */
class Observer private (child: Remote, window: TrafficWindow) extends Remote:

  /**
   * Forces an immediate bucket fold into the snapshot (useful in deterministic tests).
   */
  def refreshSnapshot: IO[Unit] = window.refresh

  override val healthCheck: Check = new Check:
    override def isUp: IO[Boolean] = child.healthCheck.isUp

    override def status: IO[RemoteStatus] =
      (child.healthCheck.status, window.snapshot).mapN((base, snap) => base.withTraffic(snap))

    override def discrete: Stream[IO, RemoteStatus] =
      Stream
        .eval(status)
        .flatMap: initial =>
          val triggers: Stream[IO, Unit] =
            Stream(
              child.healthCheck.discrete.void,
              window.discrete.drop(1).void
            ).parJoinUnbounded
          (Stream.emit(initial) ++ triggers.evalMap(_ => status)).changes

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(Clock[IO].monotonic)
      .flatMap: start =>
        Stream
          .eval(Ref.of[IO, RequestObservation](RequestObservation(ttfbNanos = None, outcome = TrafficOutcome.Success)))
          .flatMap: obsRef =>
            child(req)
              .evalTap(frame => observeFrame(obsRef, frame))
              .onFinalizeCase:
                case cats.effect.Resource.ExitCase.Succeeded  => recordFinal(obsRef, start, TrafficOutcome.Success)
                case cats.effect.Resource.ExitCase.Errored(_) =>
                  recordFinal(obsRef, start, TrafficOutcome.UpstreamError)
                case cats.effect.Resource.ExitCase.Canceled => IO.unit

  private def observeFrame(obsRef: Ref[IO, RequestObservation], frame: ResponseFrame): IO[Unit] =
    val frameOutcome = classifyFrame(frame)
    obsRef.get.flatMap: cur =>
      if cur.ttfbNanos.isDefined && cur.outcome.merge(frameOutcome) == cur.outcome then IO.unit
      else
        val ttfbIO = cur.ttfbNanos.fold(Clock[IO].monotonic.map(_.toNanos))(IO.pure)
        ttfbIO.flatMap: ttfb =>
          obsRef.update(o => RequestObservation(o.ttfbNanos.orElse(Some(ttfb)), o.outcome.merge(frameOutcome)))

  private def recordFinal(
      obsRef: Ref[IO, RequestObservation],
      start: FiniteDuration,
      exitOutcome: TrafficOutcome
  ): IO[Unit] =
    for
      obs <- obsRef.get
      end <- Clock[IO].monotonic
      ttfbNs    = obs.ttfbNanos.getOrElse(end.toNanos)
      latencyMs = math.max(0L, (ttfbNs - start.toNanos) / 1_000_000L)
      _ <- window.record(obs.outcome.merge(exitOutcome), latencyMs)
    yield ()

  private def classifyFrame(frame: ResponseFrame): TrafficOutcome = frame match
    case ResponseFrame.ErrorBodyEnd(_, _, err) =>
      err.source match
        case ErrorSource.UpstreamHttp(429, _)                     => TrafficOutcome.Throttled
        case ErrorSource.UpstreamHttp(status, _) if status >= 500 => TrafficOutcome.UpstreamError
        case _: ErrorSource.Transport                             => TrafficOutcome.UpstreamError
        case ErrorSource.Node | ErrorSource.EmptyResult | ErrorSource.Policy | _: ErrorSource.Lobster |
            _: ErrorSource.UpstreamHttp =>
          TrafficOutcome.Success
    case _ => TrafficOutcome.Success

  override def dependencies: Map[String, Remote] = Map("Observed" -> child)

object Observer:

  def make(child: Remote, config: ObserverConfig = ObserverConfig()): ResourceIO[Observer] =
    TrafficWindow
      .make(config.windowTtl, config.bucketCount, config.refreshInterval)
      .map(new Observer(child, _))
