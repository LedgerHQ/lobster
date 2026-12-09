// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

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
 * Ordered as a join-semilattice: worst outcome in a stream wins via [[merge]].
 */
enum TrafficOutcome:
  case Success, Throttled, UpstreamError

  def merge(other: TrafficOutcome): TrafficOutcome =
    if other.ordinal > this.ordinal then other else this

/**
 * Sliding time-window traffic accumulator backed by [[LongAdder]]s and an [[org.HdrHistogram.Recorder]].
 * - Hot path (`record`): wait-free, zero locks, zero heap allocations, records 100% of requests.
 * - Cold path (background fiber): drains the interval every `refreshInterval`, expires slices older
 *   than `windowTtl`, merges active histograms, and publishes exact p50/p90 in a [[TrafficSnapshot]].
 */
trait TrafficWindow:
  def record(outcome: TrafficOutcome, latencyMs: Long): IO[Unit]
  def snapshot: IO[TrafficSnapshot]
  def discrete: Stream[IO, TrafficSnapshot]
  def refresh: IO[Unit]

object TrafficWindow:

  private val MaxTrackableLatencyMs = 60_000L
  private val SignificantDigits     = 2

  private final case class TickSlice(
      recordedAtNanos: Long,
      total: Long,
      errors: Long,
      throttles: Long,
      histogram: Histogram
  )

  private def foldSlices(
      slices: Queue[TickSlice],
      nowNanos: Long,
      ttlNanos: Long,
      added: TickSlice
  ): (Queue[TickSlice], TrafficSnapshot) =
    val appended = if added.total > 0L then slices.enqueue(added) else slices
    val active   = appended.dropWhile(s => (nowNanos - s.recordedAtNanos) > ttlNanos)

    if active.isEmpty then (Queue.empty, TrafficSnapshot.empty)
    else
      val merged                     = new Histogram(1L, MaxTrackableLatencyMs, SignificantDigits)
      val (total, errors, throttles) = active.foldLeft((0L, 0L, 0L)):
        case ((t, e, th), s) =>
          merged.add(s.histogram)
          (t + s.total, e + s.errors, th + s.throttles)

      val snap = TrafficSnapshot(
        total = total,
        errorCount = errors,
        throttleCount = throttles,
        p50LatencyMs = if merged.getTotalCount > 0L then merged.getValueAtPercentile(50.0) else 0L,
        p90LatencyMs = if merged.getTotalCount > 0L then merged.getValueAtPercentile(90.0) else 0L
      )
      (active, snap)

  def make(windowTtl: FiniteDuration, refreshInterval: FiniteDuration): ResourceIO[TrafficWindow] =
    val ttlNanos = windowTtl.toNanos
    for
      totalAdder    <- IO(new LongAdder).toResource
      errorAdder    <- IO(new LongAdder).toResource
      throttleAdder <- IO(new LongAdder).toResource
      recorder      <- IO(new Recorder(1L, MaxTrackableLatencyMs, SignificantDigits)).toResource
      slicesRef     <- Ref.of[IO, Queue[TickSlice]](Queue.empty).toResource
      snapshotRef   <- SignallingRef.of[IO, TrafficSnapshot](TrafficSnapshot.empty).toResource
      refreshAction =
        for
          nowNs <- Clock[IO].monotonic.map(_.toNanos)
          slice = TickSlice(
            recordedAtNanos = nowNs,
            total = totalAdder.sumThenReset(),
            errors = errorAdder.sumThenReset(),
            throttles = throttleAdder.sumThenReset(),
            histogram = recorder.getIntervalHistogram()
          )
          nextSnap <- slicesRef.modify(foldSlices(_, nowNs, ttlNanos, slice))
          _        <- snapshotRef.update(cur => if cur == nextSnap then cur else nextSnap)
        yield ()
      _ <- refreshAction
        .andWait(refreshInterval)
        .foreverM
        .background
        .void
    yield new TrafficWindow:
      override def record(outcome: TrafficOutcome, latencyMs: Long): IO[Unit] =
        IO {
          totalAdder.increment()
          outcome match
            case TrafficOutcome.UpstreamError => errorAdder.increment()
            case TrafficOutcome.Throttled     => throttleAdder.increment()
            case TrafficOutcome.Success       => ()
          recorder.recordValue(math.min(math.max(0L, latencyMs), MaxTrackableLatencyMs))
        }

      override def snapshot: IO[TrafficSnapshot] = snapshotRef.get

      override def discrete: Stream[IO, TrafficSnapshot] = snapshotRef.discrete

      override def refresh: IO[Unit] = refreshAction
