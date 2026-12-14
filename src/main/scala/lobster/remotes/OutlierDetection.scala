// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Ref
import cats.effect.ResourceIO
import cats.effect.std.Random
import cats.effect.std.Supervisor
import fs2.Pull
import fs2.Stream
import fs2.concurrent.SignallingRef
import lobster.Check.*
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Counter
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*
import scribe.cats.io.*

/**
 * Passive consecutive-failure outlier detection wrapper for a [[Remote]] (Linkerd FailureAccrual /
 * Envoy consecutive_5xx style).
 *
 * Observes upstream failures (HTTP 4xx/5xx, transport errors, and stream failures) and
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
    healthySignal: SignallingRef[IO, (Long, Boolean)],
    supervisor: Supervisor[IO],
    random: Random[IO],
    config: OutlierDetection.Config,
    isFailure: ErrorContext => Boolean,
    instruments: OutlierDetectionInstruments
) extends Remote:

  override val healthCheck: Check = child.healthCheck && healthySignal.map(_._2)

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    def go(s: Stream[IO, ResponseFrame], failed: Boolean): Pull[IO, ResponseFrame, Boolean] =
      s.pull.uncons.flatMap:
        case None =>
          Pull.pure(failed)
        case Some((chunk, tail)) =>
          val nextFailed = failed || chunk.exists(isFailureFrame)
          Pull.output(chunk) >> go(tail, nextFailed)

    go(child(req), failed = false)
      .flatMap(failed => Pull.eval(recordOutcome(failed)))
      .handleErrorWith(e => Pull.eval(recordOutcome(failed = true)) >> Pull.raiseError[IO](e))
      .stream

  private def recordOutcome(failed: Boolean): IO[Unit] =
    stateRef
      .modify: st =>
        val (next, ejected) = OutlierDetection.record(st, failed, config)
        (next, ejected.map { case (epoch, duration) => (epoch, next.ejectionCount, duration) })
      .flatMap:
        case Some((epoch, count, duration)) =>
          for
            u <- random.nextDouble
            sleepDuration = OutlierDetection.applyJitter(duration, u)
            _ <- publishHealth(epoch, healthy = false)
            _ <- supervisor.supervise(IO.sleep(sleepDuration) *> uneject).attempt.void
            _ <- instruments.recordEjection.attempt.void
            _ <- warn(
              s"[${instruments.name}] outlier detected: ejecting for ${sleepDuration.toMillis}ms (ejection #$count)"
            ).attempt.void
          yield ()
        case None =>
          IO.unit

  private def uneject: IO[Unit] =
    stateRef
      .modify(OutlierDetection.uneject)
      .flatMap:
        case Some(epoch) =>
          publishHealth(epoch, healthy = true) *>
            info(s"[${instruments.name}] outlier ejection expired: re-admitting remote").attempt.void
        case None =>
          IO.unit

  // Monotonic publish (join-semilattice on epoch): stale transitions arriving out of order are ignored.
  private def publishHealth(epoch: Long, healthy: Boolean): IO[Unit] =
    healthySignal.update(OutlierDetection.mergeHealth(_, epoch, healthy))

  private def isFailureFrame(frame: ResponseFrame): Boolean = frame match
    case ResponseFrame.ErrorBodyEnd(_, _, err) => isFailure(err)
    case _                                     => false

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
      ejected: Boolean = false,
      epoch: Long = 0L
  )

  // Consecutive failure tracking, reset on success, and inline ejection:
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L79-L106
  private[remotes] def record(st: State, failed: Boolean, cfg: Config): (State, Option[(Long, FiniteDuration)]) =
    if st.ejected then (st, None)
    else if !failed then (st.copy(consecutiveFailures = 0, ejectionCount = 0), None)
    else
      val nextConsecutive = st.consecutiveFailures + 1
      if nextConsecutive >= math.max(1, cfg.consecutiveFailures) then
        val nextCount = st.ejectionCount + 1
        val nextEpoch = st.epoch + 1L
        val duration  = ejectionDuration(cfg.baseEjectionTime, cfg.maxEjectionTime, nextCount)
        (
          State(consecutiveFailures = 0, ejectionCount = nextCount, ejected = true, epoch = nextEpoch),
          Some((nextEpoch, duration))
        )
      else (st.copy(consecutiveFailures = nextConsecutive), None)

  // Re-admit peer after ejection window while keeping ejectionCount until a real request succeeds:
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L432-L441
  private[remotes] def uneject(st: State): (State, Option[Long]) =
    if !st.ejected then (st, None)
    else
      val nextEpoch = st.epoch + 1L
      (st.copy(consecutiveFailures = 0, ejected = false, epoch = nextEpoch), Some(nextEpoch))

  private[remotes] def mergeHealth(current: (Long, Boolean), epoch: Long, healthy: Boolean): (Long, Boolean) =
    if epoch > current._1 then (epoch, healthy) else current

  // Backoff ejection duration min(base * count, max):
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L395-L404
  private[remotes] def ejectionDuration(
      base: FiniteDuration,
      max: FiniteDuration,
      count: Int
  ): FiniteDuration =
    val maxNs     = math.max(1L, max.toNanos)
    val baseNs    = math.min(math.max(1L, base.toNanos), maxNs)
    val safeCount = math.max(1L, count.toLong)
    val ns        = if safeCount > maxNs / baseNs then maxNs else baseNs * safeCount
    ns.nanos

  // Spread re-admission across replicas so multiple instances do not stampede a recovering upstream
  // at the exact same millisecond. Unlike Envoy's additive jitter (which can exceed max_eject_time),
  // we scale multiplicatively within [90%, 100%] so `maxEjectionTime` remains a hard upper bound:
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L568-L580
  private[remotes] def applyJitter(duration: FiniteDuration, unitRandom: Double): FiniteDuration =
    val clamped = math.max(0.0, math.min(1.0, unitRandom))
    val factor  = 0.9 + 0.1 * clamped
    val ns      = math.max(1L, math.min(duration.toNanos, (duration.toNanos.toDouble * factor).toLong))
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
   * @param isFailure
   *   classifies which error responses count toward ejection (defaults to HTTP 4xx/5xx and
   *   transport errors; can also match JSON-RPC error codes or messages).
   * @param instruments
   *   OTEL counter + remote name for ejection metrics and structured logs.
   */
  def make(
      child: Remote,
      consecutiveFailures: Int = 5,
      baseEjectionTime: FiniteDuration = 30.seconds,
      maxEjectionTime: FiniteDuration = 5.minutes,
      isFailure: ErrorContext => Boolean = ErrorContext.isUpstreamFailure,
      instruments: OutlierDetectionInstruments = OutlierDetectionInstruments.noop
  ): ResourceIO[OutlierDetection] =
    val config = Config(
      consecutiveFailures = math.max(1, consecutiveFailures),
      baseEjectionTime = baseEjectionTime,
      maxEjectionTime = maxEjectionTime
    )
    for
      supervisor    <- Supervisor[IO](await = false)
      random        <- Random.scalaUtilRandom[IO].toResource
      stateRef      <- Ref.of[IO, State](State()).toResource
      healthySignal <- SignallingRef.of[IO, (Long, Boolean)]((0L, true)).toResource
    yield new OutlierDetection(
      child = child,
      stateRef = stateRef,
      healthySignal = healthySignal,
      supervisor = supervisor,
      random = random,
      config = config,
      isFailure = isFailure,
      instruments = instruments
    )

case class OutlierDetectionInstruments(name: String, ejections: Counter[IO, Long]):
  private val nameAttribute = Attribute("remote.name", name)

  def recordEjection: IO[Unit] =
    ejections.inc(nameAttribute)

object OutlierDetectionInstruments:
  def init(name: String, meter: Meter[IO]): IO[OutlierDetectionInstruments] =
    meter
      .counter[Long]("lobster_outlier_detection_ejections_number")
      .withDescription("Number of times a remote was ejected by outlier detection")
      .withUnit("{ejection}")
      .create
      .map(OutlierDetectionInstruments(name, _))

  def noop: OutlierDetectionInstruments =
    OutlierDetectionInstruments("outlier_detection", Counter.noop[IO, Long])
