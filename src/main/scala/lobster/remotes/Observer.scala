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
import fs2.concurrent.SignallingRef
import java.util.concurrent.atomic.LongAdder
import org.HdrHistogram.Histogram
import org.HdrHistogram.Recorder
import scala.collection.immutable.Queue
import scala.concurrent.duration.*

/**
 * Purely passive [[Remote]] wrapper that observes traffic metrics (5xx/transport errors, HTTP 429s,
 * TTFB latency quantiles) over a sliding time window and attaches [[TrafficStats]] to the wrapped
 * child's [[Health]]. It never blocks, alters, or rejects requests.
 */
class Observer private (
    child: Remote,
    counters: Observer.Counters,
    statsRef: SignallingRef[IO, TrafficStats],
    refreshAction: IO[Unit]
) extends Remote:

  import Observer.Outcome
  import Observer.RequestObservation

  /**
   * Forces an immediate aggregation of pending counters (useful in deterministic tests).
   */
  def refreshSnapshot: IO[Unit] = refreshAction

  override val healthCheck: Check = new Check:
    override def isUp: IO[Boolean] = child.healthCheck.isUp

    override def health: IO[Health] =
      (child.healthCheck.health, statsRef.get).mapN((h, stats) => h.copy(traffic = Some(stats)))

    override def discrete: Stream[IO, Health] =
      Stream
        .eval(health)
        .flatMap: initial =>
          val triggers: Stream[IO, Unit] =
            Stream(
              child.healthCheck.discrete.void,
              statsRef.discrete.drop(1).void
            ).parJoinUnbounded
          (Stream.emit(initial) ++ triggers.evalMap(_ => health)).changes

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(Clock[IO].monotonic)
      .flatMap: start =>
        Stream
          .eval(Ref.of[IO, RequestObservation](RequestObservation(ttfbNanos = None, outcome = Outcome.Success)))
          .flatMap: obsRef =>
            child(req)
              .evalTap(frame => observeFrame(obsRef, frame))
              .onFinalizeCase:
                case cats.effect.Resource.ExitCase.Succeeded  => recordFinal(obsRef, start, Outcome.Success)
                case cats.effect.Resource.ExitCase.Errored(_) => recordFinal(obsRef, start, Outcome.UpstreamError)
                case cats.effect.Resource.ExitCase.Canceled   => IO.unit

  private def observeFrame(obsRef: Ref[IO, RequestObservation], frame: ResponseFrame): IO[Unit] =
    val frameOutcome = classifyFrame(frame)
    obsRef.get.flatMap: cur =>
      if cur.ttfbNanos.isDefined && cur.outcome.merge(frameOutcome) == cur.outcome then IO.unit
      else
        val ttfbIO = cur.ttfbNanos.fold(Clock[IO].monotonic.map(_.toNanos))(IO.pure)
        ttfbIO.flatMap: ttfb =>
          obsRef.update(o => RequestObservation(o.ttfbNanos.orElse(Some(ttfb)), o.outcome.merge(frameOutcome)))

  private def recordFinal(obsRef: Ref[IO, RequestObservation], start: FiniteDuration, exitOutcome: Outcome): IO[Unit] =
    for
      obs <- obsRef.get
      end <- Clock[IO].monotonic
      ttfbNs    = obs.ttfbNanos.getOrElse(end.toNanos)
      latencyMs = math.max(0L, (ttfbNs - start.toNanos) / 1_000_000L)
      _ <- IO(counters.record(obs.outcome.merge(exitOutcome), latencyMs))
    yield ()

  private def classifyFrame(frame: ResponseFrame): Outcome = frame match
    case ResponseFrame.ErrorBodyEnd(_, _, err) =>
      err.source match
        case ErrorSource.UpstreamHttp(429, _)                     => Outcome.Throttled
        case ErrorSource.UpstreamHttp(status, _) if status >= 500 => Outcome.UpstreamError
        case _: ErrorSource.Transport                             => Outcome.UpstreamError
        case ErrorSource.Node | ErrorSource.EmptyResult | ErrorSource.Policy | _: ErrorSource.Lobster |
            _: ErrorSource.UpstreamHttp =>
          Outcome.Success
    case _ => Outcome.Success

  override def dependencies: Map[String, Remote] = Map("Observed" -> child)

object Observer:

  private val MaxTrackableLatencyMs = 60_000L
  private val SignificantDigits     = 2

  private enum Outcome:
    case Success, Throttled, UpstreamError

    def merge(other: Outcome): Outcome =
      if other.ordinal > this.ordinal then other else this

  private final case class RequestObservation(ttfbNanos: Option[Long], outcome: Outcome)

  private final case class Slice(
      recordedAtNanos: Long,
      requests: Long,
      errors: Long,
      throttled: Long,
      histogram: Histogram
  )

  private final class Counters:
    private val requests  = new LongAdder
    private val errors    = new LongAdder
    private val throttled = new LongAdder
    private val latency   = new Recorder(1L, MaxTrackableLatencyMs, SignificantDigits)

    def record(outcome: Outcome, latencyMs: Long): Unit =
      requests.increment()
      outcome match
        case Outcome.UpstreamError => errors.increment()
        case Outcome.Throttled     => throttled.increment()
        case Outcome.Success       => ()
      latency.recordValue(math.min(math.max(0L, latencyMs), MaxTrackableLatencyMs))

    def drain(nowNanos: Long): Slice =
      Slice(
        recordedAtNanos = nowNanos,
        requests = requests.sumThenReset(),
        errors = errors.sumThenReset(),
        throttled = throttled.sumThenReset(),
        histogram = latency.getIntervalHistogram()
      )

  private def foldSlices(
      slices: Queue[Slice],
      nowNanos: Long,
      ttlNanos: Long,
      added: Slice
  ): (Queue[Slice], TrafficStats) =
    val appended = if added.requests > 0L then slices.enqueue(added) else slices
    val active   = appended.dropWhile(s => (nowNanos - s.recordedAtNanos) > ttlNanos)

    if active.isEmpty then (Queue.empty, TrafficStats.empty)
    else
      val merged                        = new Histogram(1L, MaxTrackableLatencyMs, SignificantDigits)
      val (requests, errors, throttled) = active.foldLeft((0L, 0L, 0L)):
        case ((r, e, th), s) =>
          merged.add(s.histogram)
          (r + s.requests, e + s.errors, th + s.throttled)

      val stats = TrafficStats(
        requests = requests,
        errors = errors,
        throttled = throttled,
        p50Ms = if merged.getTotalCount > 0L then merged.getValueAtPercentile(50.0) else 0L,
        p90Ms = if merged.getTotalCount > 0L then merged.getValueAtPercentile(90.0) else 0L
      )
      (active, stats)

  def make(
      child: Remote,
      windowTtl: FiniteDuration = 60.seconds,
      refreshInterval: FiniteDuration = 250.millis
  ): ResourceIO[Observer] =
    val ttlNanos = windowTtl.toNanos
    for
      counters  <- IO(new Counters).toResource
      slicesRef <- Ref.of[IO, Queue[Slice]](Queue.empty).toResource
      statsRef  <- SignallingRef.of[IO, TrafficStats](TrafficStats.empty).toResource
      refreshAction =
        for
          nowNs     <- Clock[IO].monotonic.map(_.toNanos)
          slice     <- IO(counters.drain(nowNs))
          nextStats <- slicesRef.modify(foldSlices(_, nowNs, ttlNanos, slice))
          _         <- statsRef.update(cur => if cur == nextStats then cur else nextStats)
        yield ()
      _ <- refreshAction
        .andWait(refreshInterval)
        .foreverM
        .background
        .void
    yield new Observer(child, counters, statsRef, refreshAction)
