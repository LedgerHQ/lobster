// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.Clock
import cats.effect.IO
import cats.effect.ResourceIO
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.SignallingRef
import java.util.concurrent.atomic.LongAdder
import scala.annotation.tailrec
import scala.concurrent.duration.*

/**
 * Ordered as a join-semilattice: worst outcome in a stream wins via [[merge]].
 */
enum TrafficOutcome:
  case Success, Throttled, UpstreamError

  def merge(other: TrafficOutcome): TrafficOutcome =
    if other.ordinal > this.ordinal then other else this

/**
 * Sliding time-window traffic accumulator.
 * - Hot path (`record`): lock-free [[LongAdder]] increments with zero heap allocations.
 * - Background fiber: periodically folds active time buckets into a [[TrafficSnapshot]] without sorting.
 */
trait TrafficWindow:
  def record(outcome: TrafficOutcome, latencyMs: Long): IO[Unit]
  def snapshot: IO[TrafficSnapshot]
  def discrete: Stream[IO, TrafficSnapshot]
  def refresh: IO[Unit]

object TrafficWindow:

  private object LatencyBins:
    inline val Count = 32

    def binFor(latencyMs: Long): Int =
      if latencyMs <= 0L then 0
      else math.min(Count - 1, 64 - java.lang.Long.numberOfLeadingZeros(latencyMs))

    def upperBoundMs(bin: Int): Long =
      if bin <= 0 then 0L else 1L << (bin - 1)

    def percentile(bins: Array[Long], total: Long, pct: Int): Long =
      val target = ((total - 1L) * pct) / 100L

      @tailrec
      def loop(idx: Int, seen: Long): Long =
        if idx >= Count then upperBoundMs(Count - 1)
        else
          val next = seen + bins(idx)
          if next > target then upperBoundMs(idx)
          else loop(idx + 1, next)

      loop(0, 0L)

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
        latencyBins.foreach(_.reset())
        epoch = newEpoch

    def record(outcome: TrafficOutcome, latencyMs: Long): Unit =
      total.increment()
      outcome match
        case TrafficOutcome.UpstreamError => errors.increment()
        case TrafficOutcome.Throttled     => throttles.increment()
        case TrafficOutcome.Success       => ()
      latencyBins(LatencyBins.binFor(latencyMs)).increment()

  private final class Accumulator(bucketCount: Int, bucketNanos: Long):
    require(bucketCount > 0, "bucketCount must be > 0")
    require(bucketNanos > 0L, "windowTtl / bucketCount must be > 0ns")

    private val buckets = Array.fill(bucketCount)(new Bucket)

    def record(outcome: TrafficOutcome, latencyMs: Long, nowNanos: Long): Unit =
      val epoch  = Math.floorDiv(nowNanos, bucketNanos)
      val bucket = buckets(Math.floorMod(epoch, bucketCount).toInt)
      if bucket.epoch != epoch then bucket.rotate(epoch)
      bucket.record(outcome, latencyMs)

    def foldActive(nowNanos: Long, scratchBins: Array[Long]): TrafficSnapshot =
      val currentEpoch = Math.floorDiv(nowNanos, bucketNanos)
      val minEpoch     = currentEpoch - bucketCount + 1L
      java.util.Arrays.fill(scratchBins, 0L)

      @tailrec
      def addBins(bucket: Bucket, idx: Int): Unit =
        if idx < LatencyBins.Count then
          scratchBins(idx) += bucket.latencyBins(idx).sum()
          addBins(bucket, idx + 1)

      @tailrec
      def foldBuckets(idx: Int, total: Long, errors: Long, throttles: Long): TrafficSnapshot =
        if idx >= bucketCount then
          if total == 0L then TrafficSnapshot.empty
          else
            val p50 = LatencyBins.percentile(scratchBins, total, 50)
            val p90 = LatencyBins.percentile(scratchBins, total, 90)
            TrafficSnapshot(total, errors, throttles, p50, p90)
        else
          val bucket = buckets(idx)
          val ep     = bucket.epoch
          if ep >= minEpoch && ep <= currentEpoch then
            addBins(bucket, 0)
            foldBuckets(
              idx + 1,
              total + bucket.total.sum(),
              errors + bucket.errors.sum(),
              throttles + bucket.throttles.sum()
            )
          else foldBuckets(idx + 1, total, errors, throttles)

      foldBuckets(0, 0L, 0L, 0L)

  def make(
      windowTtl: FiniteDuration,
      bucketCount: Int,
      refreshInterval: FiniteDuration
  ): ResourceIO[TrafficWindow] =
    val bucketNanos = math.max(1L, windowTtl.toNanos / bucketCount.toLong)
    for
      acc         <- IO(new Accumulator(bucketCount, bucketNanos)).toResource
      snapshotRef <- SignallingRef.of[IO, TrafficSnapshot](TrafficSnapshot.empty).toResource
      bgScratch   <- IO(new Array[Long](LatencyBins.Count)).toResource
      refreshWith = (bins: Array[Long]) =>
        Clock[IO].monotonic.flatMap: now =>
          val next = acc.foldActive(now.toNanos, bins)
          snapshotRef.update(cur => if cur == next then cur else next)
      _ <- refreshWith(bgScratch)
        .andWait(refreshInterval)
        .foreverM
        .background
        .void
    yield new TrafficWindow:
      override def record(outcome: TrafficOutcome, latencyMs: Long): IO[Unit] =
        Clock[IO].monotonic.flatMap(now => IO(acc.record(outcome, latencyMs, now.toNanos)))

      override def snapshot: IO[TrafficSnapshot] = snapshotRef.get

      override def discrete: Stream[IO, TrafficSnapshot] = snapshotRef.discrete

      override def refresh: IO[Unit] =
        IO(new Array[Long](LatencyBins.Count)).flatMap(refreshWith)
