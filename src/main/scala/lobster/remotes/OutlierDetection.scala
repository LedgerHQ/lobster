// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.Clock
import cats.effect.IO
import cats.effect.Ref
import cats.effect.ResourceIO
import cats.effect.std.Mutex
import fs2.Stream
import fs2.concurrent.SignallingRef
import lobster.Check.*
import scala.concurrent.duration.*

/**
 * Passive Envoy-style outlier detection wrapper for a [[Remote]].
 *
 * Observes upstream failures (HTTP 5xx, HTTP 429, transport errors, and stream failures) and
 * temporarily ejects the child by setting its [[healthCheck]] to `false` for
 * `min(baseEjectionTime * consecutiveEjections, maxEjectionTime)`.
 *
 * Two standard triggers are supported:
 *   1. Inline ejection on `consecutiveFailures` consecutive upstream failures.
 *   2. Periodic ejection every `interval` when `failureRate >= failureRateThreshold` with at least
 *      `minRequestVolume` requests.
 *
 * Because ejection flows through [[Check]], `LoadBalancer`, `Failover`, `Fallback`, `Switch`,
 * `Instrumented`, and `Flowchart` automatically react without any extra wiring.
 */
class OutlierDetection private (
    child: Remote,
    stateRef: Ref[IO, OutlierDetection.State],
    healthySignal: SignallingRef[IO, Boolean],
    syncHealth: IO[Unit],
    consecutiveThreshold: Int,
    baseEjectionTime: FiniteDuration,
    maxEjectionTime: FiniteDuration,
    evaluateIntervalAction: IO[Unit]
) extends Remote:

  /**
   * Forces an immediate interval evaluation (useful in deterministic tests).
   */
  private[remotes] def evaluateInterval: IO[Unit] = evaluateIntervalAction

  override val healthCheck: Check = child.healthCheck && healthySignal

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(Ref.of[IO, Boolean](false))
      .flatMap: failedRef =>
        child(req).chunks
          .evalTap: chunk =>
            if chunk.exists(isUpstreamFailure) then failedRef.set(true) else IO.unit
          .unchunks
          .onFinalizeCase:
            case cats.effect.Resource.ExitCase.Succeeded  => failedRef.get.flatMap(recordOutcome)
            case cats.effect.Resource.ExitCase.Errored(_) => recordOutcome(failed = true)
            case cats.effect.Resource.ExitCase.Canceled   => IO.unit

  // Consecutive failure tracking, reset on success, and inline ejection:
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L79-L106
  private def recordOutcome(failed: Boolean): IO[Unit] =
    Clock[IO].monotonic
      .map(_.toNanos)
      .flatMap: nowNs =>
        stateRef
          .modify: st =>
            val counted = st.copy(
              intervalTotal = st.intervalTotal + 1L,
              intervalFailures = if failed then st.intervalFailures + 1L else st.intervalFailures
            )
            val next =
              if counted.ejectedUntilNanos.isDefined then counted
              else if !failed then counted.copy(consecutiveFailures = 0)
              else
                val nextConsecutive = counted.consecutiveFailures + 1
                if consecutiveThreshold > 0 && nextConsecutive >= consecutiveThreshold then
                  val nextCount  = counted.ejectionCount + 1
                  val ejectionNs = OutlierDetection.ejectionDurationNanos(baseEjectionTime, maxEjectionTime, nextCount)
                  counted.copy(
                    consecutiveFailures = 0,
                    ejectionCount = nextCount,
                    ejectedUntilNanos = Some(nowNs + ejectionNs)
                  )
                else counted.copy(consecutiveFailures = nextConsecutive)
            val transitioned = st.ejectedUntilNanos.isEmpty != next.ejectedUntilNanos.isEmpty
            (next, transitioned)
          .flatMap(transitioned => if transitioned then syncHealth else IO.unit)

  private def isUpstreamFailure(frame: ResponseFrame): Boolean = frame match
    case ResponseFrame.ErrorBodyEnd(_, _, err) =>
      err.source match
        case ErrorSource.UpstreamHttp(429, _)                     => true
        case ErrorSource.UpstreamHttp(status, _) if status >= 500 => true
        case _: ErrorSource.Transport                             => true
        case ErrorSource.Node | ErrorSource.EmptyResult | ErrorSource.Policy | _: ErrorSource.Lobster |
            _: ErrorSource.UpstreamHttp =>
          false
    case _ => false

  override def dependencies: Map[String, Remote] = Map("OutlierDetection" -> child)

object OutlierDetection:

  private final case class State(
      intervalTotal: Long = 0L,
      intervalFailures: Long = 0L,
      consecutiveFailures: Int = 0,
      ejectionCount: Int = 0,
      ejectedUntilNanos: Option[Long] = None
  )

  // Backoff ejection duration min(base * count, max):
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L395-L404
  private[remotes] def ejectionDurationNanos(
      base: FiniteDuration,
      max: FiniteDuration,
      count: Int
  ): Long =
    val baseNs = math.max(1L, base.toNanos)
    val maxNs  = math.max(baseNs, max.toNanos)
    val maxMul = math.max(1L, maxNs / baseNs)
    math.min(baseNs * math.min(math.max(1L, count.toLong), maxMul), maxNs)

  def make(
      child: Remote,
      consecutiveFailures: Int = 5,
      failureRateThreshold: Double = 0.85,
      minRequestVolume: Long = 50L,
      interval: FiniteDuration = 10.seconds,
      baseEjectionTime: FiniteDuration = 30.seconds,
      maxEjectionTime: FiniteDuration = 5.minutes
  ): ResourceIO[OutlierDetection] =
    for
      stateRef        <- Ref.of[IO, State](State()).toResource
      healthySignal   <- SignallingRef.of[IO, Boolean](true).toResource
      healthSyncMutex <- Mutex[IO].toResource
      syncHealth = healthSyncMutex.lock.surround:
        stateRef.get.flatMap(st => healthySignal.set(st.ejectedUntilNanos.isEmpty))
      evaluateAction = Clock[IO].monotonic
        .map(_.toNanos)
        .flatMap: nowNs =>
          stateRef
            .modify: st =>
              val reset = st.copy(intervalTotal = 0L, intervalFailures = 0L)
              val next  = reset.ejectedUntilNanos match
                // Uneject once ejection window expires:
                // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L389-L405
                case Some(untilNs) if nowNs >= untilNs =>
                  reset.copy(ejectedUntilNanos = None, consecutiveFailures = 0)
                case Some(_) =>
                  reset
                case None =>
                  val rate =
                    if st.intervalTotal == 0L then 0.0 else st.intervalFailures.toDouble / st.intervalTotal.toDouble
                  // Failure-percentage ejection gated by minRequestVolume:
                  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L855-L874
                  if st.intervalTotal >= minRequestVolume && rate >= failureRateThreshold then
                    val nextCount  = reset.ejectionCount + 1
                    val ejectionNs = ejectionDurationNanos(baseEjectionTime, maxEjectionTime, nextCount)
                    reset.copy(
                      consecutiveFailures = 0,
                      ejectionCount = nextCount,
                      ejectedUntilNanos = Some(nowNs + ejectionNs)
                    )
                  else
                    // Decay ejection backoff while host stays healthy:
                    // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L899-L908
                    val decayedCount = math.max(0, reset.ejectionCount - 1)
                    reset.copy(ejectionCount = decayedCount)
              val transitioned = st.ejectedUntilNanos.isEmpty != next.ejectedUntilNanos.isEmpty
              (next, transitioned)
            .flatMap(transitioned => if transitioned then syncHealth else IO.unit)
      _ <- evaluateAction
        .andWait(interval)
        .foreverM
        .background
    yield new OutlierDetection(
      child = child,
      stateRef = stateRef,
      healthySignal = healthySignal,
      syncHealth = syncHealth,
      consecutiveThreshold = consecutiveFailures,
      baseEjectionTime = baseEjectionTime,
      maxEjectionTime = maxEjectionTime,
      evaluateIntervalAction = evaluateAction
    )
