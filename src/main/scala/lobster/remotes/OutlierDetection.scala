// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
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
    stateRef: SignallingRef[IO, OutlierDetection.State],
    supervisor: Supervisor[IO],
    random: Random[IO],
    config: OutlierDetection.Config,
    isFailure: ErrorContext => Boolean,
    instruments: OutlierDetectionInstruments
) extends Remote:

  override val healthCheck: Check =
    child.healthCheck && stateRef.map(_.isHealthy)

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    observe(child(req), failed = false)
      .flatMap(failed => Pull.eval(recordOutcome(failed)))
      .handleErrorWith(e => Pull.eval(recordOutcome(failed = true)) >> Pull.raiseError[IO](e))
      .stream

  private def observe(s: Stream[IO, ResponseFrame], failed: Boolean): Pull[IO, ResponseFrame, Boolean] =
    s.pull.uncons.flatMap:
      case None                => Pull.pure(failed)
      case Some((chunk, tail)) => Pull.output(chunk) >> observe(tail, failed || chunk.exists(isFailureFrame))

  private def recordOutcome(failed: Boolean): IO[Unit] =
    stateRef.get.flatMap:
      // Fast path: skip SignallingRef.modify (and discrete subscriber wakeups) when state cannot change.
      case OutlierDetection.State.Ejected(_)               => IO.unit
      case OutlierDetection.State.Healthy(0, 0) if !failed => IO.unit
      case _                                               =>
        IO.uncancelable: _ =>
          stateRef
            .modify(_.onOutcome(failed, config))
            .flatMap(_.fold(IO.unit)(scheduleReAdmission))

  private def scheduleReAdmission(ejection: OutlierDetection.Ejection): IO[Unit] =
    for
      u <- random.nextDouble
      delay = OutlierDetection.applyJitter(ejection.duration, u)
      _ <- supervisor.supervise(IO.sleep(delay) *> uneject).attempt.void
      _ <- instruments.recordEjection.attempt.void
      _ <- warn(
        s"[${instruments.name}] outlier detected: ejecting for ${delay.toMillis}ms (ejection #${ejection.count})"
      ).attempt.void
    yield ()

  private def uneject: IO[Unit] =
    stateRef
      .modify(_.uneject)
      .flatMap:
        case true  => info(s"[${instruments.name}] outlier ejection expired: re-admitting remote").attempt.void
        case false => IO.unit

  private def isFailureFrame(frame: ResponseFrame): Boolean = frame match
    case ResponseFrame.ErrorBodyEnd(_, _, err) => isFailure(err)
    case _                                     => false

  override def dependencies: Map[String, Remote] = Map("guards" -> child)

object OutlierDetection:

  private[remotes] final case class Config(
      consecutiveFailures: Int,
      baseEjectionTime: FiniteDuration,
      maxEjectionTime: FiniteDuration
  )

  private[remotes] final case class Ejection(count: Int, duration: FiniteDuration)

  // Consecutive failure tracking, backoff ejection, and re-admission:
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L79-L106
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L432-L441
  private[remotes] enum State:
    case Healthy(consecutiveFailures: Int = 0, ejectionCount: Int = 0)
    case Ejected(ejectionCount: Int)

    def isHealthy: Boolean = this match
      case Healthy(_, _) => true
      case Ejected(_)    => false

    def onOutcome(failed: Boolean, cfg: Config): (State, Option[Ejection]) = this match
      case Ejected(_) =>
        (this, None)
      case Healthy(_, _) if !failed =>
        (Healthy(), None)
      case Healthy(failures, ejections) =>
        val nextFailures = failures + 1
        if nextFailures >= cfg.consecutiveFailures.max(1) then
          val nextCount = if ejections < Int.MaxValue then ejections + 1 else ejections
          val duration  = ejectionDuration(cfg.baseEjectionTime, cfg.maxEjectionTime, nextCount)
          (Ejected(nextCount), Some(Ejection(nextCount, duration)))
        else (Healthy(nextFailures, ejections), None)

    // Keep ejectionCount until a real request succeeds so repeat ejections back off.
    def uneject: (State, Boolean) = this match
      case Ejected(count) => (Healthy(consecutiveFailures = 0, ejectionCount = count), true)
      case Healthy(_, _)  => (this, false)

  // Backoff ejection duration min(base * count, max):
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L395-L404
  private[remotes] def ejectionDuration(base: FiniteDuration, max: FiniteDuration, count: Int): FiniteDuration =
    val capNs  = max.toNanos.max(1L)
    val stepNs = base.toNanos.max(1L).min(capNs)
    val n      = count.toLong.max(1L)
    (if n > capNs / stepNs then capNs else stepNs * n).nanos

  // Multiplicative jitter in [90%, 100%] so replicas do not re-admit in lockstep while keeping maxEjectionTime a hard cap:
  // https://github.com/envoyproxy/envoy/blob/07ab705e83a043e9e5e0a93923be57798760e74d/source/common/upstream/outlier_detection_impl.cc#L568-L580
  private[remotes] def applyJitter(duration: FiniteDuration, unitRandom: Double): FiniteDuration =
    val factor = 0.9 + 0.1 * unitRandom.max(0.0).min(1.0)
    (duration.toNanos * factor).toLong.max(1L).min(duration.toNanos).nanos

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
      consecutiveFailures = consecutiveFailures.max(1),
      baseEjectionTime = baseEjectionTime,
      maxEjectionTime = maxEjectionTime
    )
    for
      supervisor <- Supervisor[IO](await = false)
      random     <- Random.scalaUtilRandom[IO].toResource
      stateRef   <- SignallingRef.of[IO, State](State.Healthy()).toResource
    yield new OutlierDetection(
      child = child,
      stateRef = stateRef,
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
