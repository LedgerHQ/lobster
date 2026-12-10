// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Ref
import cats.effect.ResourceIO
import cats.effect.std.Mutex
import cats.effect.std.Supervisor
import fs2.Stream
import fs2.concurrent.SignallingRef
import lobster.Check.*
import scala.concurrent.duration.*

/**
 * Passive consecutive-failure outlier detection wrapper for a [[Remote]] (Linkerd FailureAccrual /
 * Envoy consecutive_5xx style).
 *
 * Observes upstream failures (HTTP 5xx, HTTP 429, transport errors, and stream failures) and
 * temporarily ejects the child by setting its [[healthCheck]] to `false` for
 * `min(baseEjectionTime * ejectionCount, maxEjectionTime)`. When healthy, no background polling
 * runs; on ejection, a single supervised timer re-admits the child once the window expires.
 *
 * Because ejection flows through [[Check]], `LoadBalancer`, `Failover`, `Fallback`, `Switch`,
 * `Instrumented`, and `Flowchart` automatically react without any extra wiring.
 */
class OutlierDetection private (
    child: Remote,
    stateRef: Ref[IO, OutlierDetection.State],
    healthySignal: SignallingRef[IO, Boolean],
    syncHealth: IO[Unit],
    supervisor: Supervisor[IO],
    config: OutlierDetection.Config
) extends Remote:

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

  private def recordOutcome(failed: Boolean): IO[Unit] =
    stateRef
      .modify(st => OutlierDetection.record(st, failed, config))
      .flatMap:
        case Some(duration) =>
          syncHealth *> supervisor.supervise(IO.sleep(duration) *> uneject).void
        case None =>
          IO.unit

  private def uneject: IO[Unit] =
    stateRef
      .modify: st =>
        val next         = OutlierDetection.uneject(st)
        val transitioned = st.ejected != next.ejected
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

  private[remotes] final case class Config(
      consecutiveFailures: Int,
      baseEjectionTime: FiniteDuration,
      maxEjectionTime: FiniteDuration
  )

  private[remotes] final case class State(
      consecutiveFailures: Int = 0,
      ejectionCount: Int = 0,
      ejected: Boolean = false
  )

  // Consecutive failure tracking, reset on success, and inline ejection:
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L79-L106
  private[remotes] def record(st: State, failed: Boolean, cfg: Config): (State, Option[FiniteDuration]) =
    if st.ejected then (st, None)
    else if !failed then (State(), None)
    else
      val nextConsecutive = st.consecutiveFailures + 1
      if nextConsecutive >= math.max(1, cfg.consecutiveFailures) then
        val nextCount = st.ejectionCount + 1
        val duration  = ejectionDuration(cfg.baseEjectionTime, cfg.maxEjectionTime, nextCount)
        (State(consecutiveFailures = 0, ejectionCount = nextCount, ejected = true), Some(duration))
      else (st.copy(consecutiveFailures = nextConsecutive), None)

  // Re-admit peer after ejection window while keeping ejectionCount until a real request succeeds:
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L432-L436
  private[remotes] def uneject(st: State): State =
    st.copy(consecutiveFailures = 0, ejected = false)

  // Backoff ejection duration min(base * count, max):
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L395-L404
  private[remotes] def ejectionDuration(
      base: FiniteDuration,
      max: FiniteDuration,
      count: Int
  ): FiniteDuration =
    val baseNs    = math.max(1L, base.toNanos)
    val maxNs     = math.max(baseNs, max.toNanos)
    val safeCount = math.max(1L, count.toLong)
    val ns        = if safeCount > maxNs / baseNs then maxNs else baseNs * safeCount
    ns.nanos

  /**
   * Wraps `child` with passive consecutive-failure outlier detection.
   *
   * @param child
   *   the remote to observe and eject when upstream errors occur.
   * @param consecutiveFailures
   *   how many upstream errors in a row eject the remote (clamped to at least 1).
   * @param baseEjectionTime
   *   ejection duration on the first ejection; repeat ejections multiply this duration until a
   *   request succeeds.
   * @param maxEjectionTime
   *   maximum ejection duration cap.
   */
  def make(
      child: Remote,
      consecutiveFailures: Int = 5,
      baseEjectionTime: FiniteDuration = 30.seconds,
      maxEjectionTime: FiniteDuration = 5.minutes
  ): ResourceIO[OutlierDetection] =
    val config = Config(
      consecutiveFailures = math.max(1, consecutiveFailures),
      baseEjectionTime = baseEjectionTime,
      maxEjectionTime = maxEjectionTime
    )
    for
      supervisor      <- Supervisor[IO](await = false)
      stateRef        <- Ref.of[IO, State](State()).toResource
      healthySignal   <- SignallingRef.of[IO, Boolean](true).toResource
      healthSyncMutex <- Mutex[IO].toResource
      syncHealth = healthSyncMutex.lock.surround:
        stateRef.get.flatMap(st => healthySignal.set(!st.ejected))
    yield new OutlierDetection(
      child = child,
      stateRef = stateRef,
      healthySignal = healthySignal,
      syncHealth = syncHealth,
      supervisor = supervisor,
      config = config
    )
