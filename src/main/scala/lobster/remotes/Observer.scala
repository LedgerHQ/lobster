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
import scala.concurrent.duration.*

final case class ObserverConfig(
    windowTtl: FiniteDuration = 60.seconds,
    bucketCount: Int = 60,
    refreshInterval: FiniteDuration = 250.millis
)

// Ordered as a join-semilattice: worst outcome in a stream wins via `math.max`.
private object OutcomeKind:
  inline val Success       = 0
  inline val Throttled     = 1
  inline val UpstreamError = 2

private object LatencyBins:
  inline val Count = 32

  def binFor(latencyMs: Long): Int =
    if latencyMs <= 0L then 0
    else math.min(Count - 1, 64 - java.lang.Long.numberOfLeadingZeros(latencyMs))

  def upperBoundMs(bin: Int): Long =
    if bin <= 0 then 0L else 1L << (bin - 1)

  def percentile(bins: Array[Long], total: Long, pct: Int): Long =
    val target = ((total - 1L) * pct) / 100L
    var seen   = 0L
    var i      = 0
    while i < Count do
      seen += bins(i)
      if seen > target then return upperBoundMs(i)
      i += 1
    upperBoundMs(Count - 1)

private final class Bucket:
  @volatile var epoch: Long = Long.MinValue
  val total                 = new LongAdder
  val errors                = new LongAdder
  val throttles             = new LongAdder
  val latencyBins           = Array.fill(LatencyBins.Count)(new LongAdder)

  def rotate(newEpoch: Long): Unit = synchronized:
    if epoch != newEpoch then
      total.reset()
      errors.reset()
      throttles.reset()
      var i = 0
      while i < LatencyBins.Count do
        latencyBins(i).reset()
        i += 1
      epoch = newEpoch

  def record(kind: Int, latencyMs: Long): Unit =
    total.increment()
    kind match
      case OutcomeKind.UpstreamError => errors.increment()
      case OutcomeKind.Throttled     => throttles.increment()
      case _                         => ()
    latencyBins(LatencyBins.binFor(latencyMs)).increment()

/**
 * Lock-free time-bucketed traffic accumulator backed by [[LongAdder]]s.
 * - Hot path (`record`): wait-free striped increments, zero heap allocations.
 * - Cold path (`snapshot`): folds active buckets into a [[TrafficSnapshot]] without sorting.
 */
private final class TrafficAccumulator(bucketCount: Int, bucketNanos: Long):
  require(bucketCount > 0, "bucketCount must be > 0")
  require(bucketNanos > 0L, "windowTtl / bucketCount must be > 0ns")

  private val buckets = Array.fill(bucketCount)(new Bucket)

  def record(kind: Int, latencyMs: Long, nowNanos: Long): Unit =
    val epoch  = Math.floorDiv(nowNanos, bucketNanos)
    val bucket = buckets(Math.floorMod(epoch, bucketCount).toInt)
    if bucket.epoch != epoch then bucket.rotate(epoch)
    bucket.record(kind, latencyMs)

  def snapshot(nowNanos: Long, scratchBins: Array[Long]): TrafficSnapshot =
    val currentEpoch = Math.floorDiv(nowNanos, bucketNanos)
    val minEpoch     = currentEpoch - bucketCount + 1L
    var total        = 0L
    var errors       = 0L
    var throttles    = 0L
    java.util.Arrays.fill(scratchBins, 0L)

    var b = 0
    while b < bucketCount do
      val bucket = buckets(b)
      val ep     = bucket.epoch
      if ep >= minEpoch && ep <= currentEpoch then
        total += bucket.total.sum()
        errors += bucket.errors.sum()
        throttles += bucket.throttles.sum()
        var i = 0
        while i < LatencyBins.Count do
          scratchBins(i) += bucket.latencyBins(i).sum()
          i += 1
      b += 1

    if total == 0L then TrafficSnapshot.empty
    else
      val p50 = LatencyBins.percentile(scratchBins, total, 50)
      val p90 = LatencyBins.percentile(scratchBins, total, 90)
      TrafficSnapshot(total, errors, throttles, p50, p90)

private final case class RequestObs(ttfbNanos: Long, kind: Int)

/**
 * Purely passive [[Remote]] wrapper that observes traffic metrics (5xx/transport errors, HTTP 429s,
 * empty results, TTFB latency quantiles) over a sliding time window and monotonically enriches the
 * wrapped child's [[RemoteStatus]] AST. It never blocks, alters, or rejects requests.
 */
class Observer private (
    child: Remote,
    accumulator: TrafficAccumulator,
    snapshotRef: SignallingRef[IO, TrafficSnapshot],
    refreshAction: IO[Unit]
) extends Remote:

  /**
   * Forces an immediate bucket fold into the snapshot (useful in deterministic tests).
   */
  def refreshSnapshot: IO[Unit] = refreshAction

  override val healthCheck: Check = new Check:
    override def isUp: IO[Boolean] = child.healthCheck.isUp

    override def status: IO[RemoteStatus] =
      (child.healthCheck.status, snapshotRef.get).mapN((base, snap) => base.withTraffic(snap))

    override def discrete: Stream[IO, RemoteStatus] =
      Stream
        .eval(status)
        .flatMap: initial =>
          val triggers: Stream[IO, Unit] =
            Stream(
              child.healthCheck.discrete.void,
              snapshotRef.discrete.drop(1).void
            ).parJoinUnbounded
          (Stream.emit(initial) ++ triggers.evalMap(_ => status)).changes

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(Clock[IO].monotonic)
      .flatMap: start =>
        Stream
          .eval(Ref.of[IO, RequestObs](RequestObs(ttfbNanos = -1L, kind = OutcomeKind.Success)))
          .flatMap: obsRef =>
            child(req)
              .evalTap(frame => observeFrame(obsRef, frame))
              .onFinalizeCase:
                case cats.effect.Resource.ExitCase.Succeeded =>
                  finalizeRequest(obsRef, start, OutcomeKind.Success)
                case cats.effect.Resource.ExitCase.Errored(_) =>
                  finalizeRequest(obsRef, start, OutcomeKind.UpstreamError)
                case cats.effect.Resource.ExitCase.Canceled =>
                  IO.unit

  private def observeFrame(obsRef: Ref[IO, RequestObs], frame: ResponseFrame): IO[Unit] =
    val frameKind = classifyFrame(frame)
    obsRef.get.flatMap: cur =>
      if cur.ttfbNanos >= 0L && frameKind <= cur.kind then IO.unit
      else
        val ttfbIO = if cur.ttfbNanos >= 0L then IO.pure(cur.ttfbNanos) else Clock[IO].monotonic.map(_.toNanos)
        ttfbIO.flatMap(ttfb =>
          obsRef.update(o => RequestObs(if o.ttfbNanos >= 0L then o.ttfbNanos else ttfb, math.max(o.kind, frameKind)))
        )

  private def finalizeRequest(obsRef: Ref[IO, RequestObs], start: FiniteDuration, exitKind: Int): IO[Unit] =
    for
      obs <- obsRef.get
      end <- Clock[IO].monotonic
      nowNs     = end.toNanos
      ttfbNs    = if obs.ttfbNanos >= 0L then obs.ttfbNanos else nowNs
      latencyMs = math.max(0L, (ttfbNs - start.toNanos) / 1_000_000L)
      kind      = math.max(obs.kind, exitKind)
      _ <- IO(accumulator.record(kind, latencyMs, nowNs))
    yield ()

  private def classifyFrame(frame: ResponseFrame): Int = frame match
    case ResponseFrame.ErrorBodyEnd(_, _, err) =>
      err.source match
        case ErrorSource.UpstreamHttp(429, _)                     => OutcomeKind.Throttled
        case ErrorSource.UpstreamHttp(status, _) if status >= 500 => OutcomeKind.UpstreamError
        case _: ErrorSource.Transport                             => OutcomeKind.UpstreamError
        case ErrorSource.Node | ErrorSource.EmptyResult | ErrorSource.Policy | _: ErrorSource.Lobster |
            _: ErrorSource.UpstreamHttp =>
          OutcomeKind.Success
    case _ => OutcomeKind.Success

  override def dependencies: Map[String, Remote] = Map("Observed" -> child)

object Observer:

  def make(child: Remote, config: ObserverConfig = ObserverConfig()): ResourceIO[Observer] =
    val bucketNanos = math.max(1L, config.windowTtl.toNanos / config.bucketCount.toLong)
    for
      accumulator <- IO(new TrafficAccumulator(config.bucketCount, bucketNanos)).toResource
      snapshotRef <- SignallingRef.of[IO, TrafficSnapshot](TrafficSnapshot.empty).toResource
      bgScratch   <- IO(new Array[Long](LatencyBins.Count)).toResource
      refreshWith = (bins: Array[Long]) =>
        Clock[IO].monotonic.flatMap: now =>
          val next = accumulator.snapshot(now.toNanos, bins)
          snapshotRef.update(cur => if cur == next then cur else next)
      _ <- refreshWith(bgScratch)
        .andWait(config.refreshInterval)
        .foreverM
        .background
        .void
    yield new Observer(
      child,
      accumulator,
      snapshotRef,
      IO(new Array[Long](LatencyBins.Count)).flatMap(refreshWith)
    )
