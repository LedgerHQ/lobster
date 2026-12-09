// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.Ref
import cats.effect.ResourceIO
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.SignallingRef
import scala.concurrent.duration.FiniteDuration

final case class TrafficStats(
    requests: Long,
    errors: Long,
    throttled: Long,
    p50Ms: Long,
    p90Ms: Long
):
  def errorRate: Double    = if requests == 0L then 0.0 else errors.toDouble / requests.toDouble
  def throttleRate: Double = if requests == 0L then 0.0 else throttled.toDouble / requests.toDouble

object TrafficStats:
  val empty: TrafficStats = TrafficStats(0L, 0L, 0L, 0L, 0L)

final case class Health(
    up: Boolean,
    traffic: Option[TrafficStats] = None
)

object Health:
  given cats.kernel.Eq[Health] = cats.kernel.Eq.fromUniversalEquals

  val up: Health   = Health(up = true)
  val down: Health = Health(up = false)

/**
 * Health check separating the hot path ([[isUp]], called on every routed request)
 * from the cold path ([[health]] and [[discrete]], used by admin endpoints, metrics, and
 * background ranking).
 */
trait Check:
  /**
   * Hot path: O(1) or short-circuiting.
   */
  def isUp: IO[Boolean]

  /**
   * Cold path: current [[Health]] snapshot (availability + optional observed traffic stats).
   */
  def health: IO[Health]

  /**
   * Stream of [[Health]] changes.
   */
  def discrete: Stream[IO, Health]

  final def ||(other: Check): Check = Check.anyOf(List(this, other))
  final def &&(other: Check): Check = Check.allOf(List(this, other))

object Check:
  val always: Check = constant(Health.up)
  val never: Check  = constant(Health.down)

  def constant(h: Health): Check = new Check:
    private val upIO: IO[Boolean]    = IO.pure(h.up)
    private val healthIO: IO[Health] = IO.pure(h)

    override def isUp: IO[Boolean]            = upIO
    override def health: IO[Health]           = healthIO
    override def discrete: Stream[IO, Health] = Stream.emit(h)

  def apply(value: Boolean): Check =
    if value then always else never

  def anyOf(checks: Iterable[Check]): Check =
    val vec = checks.toVector
    if vec.isEmpty then never
    else if vec.size == 1 then vec.head
    else
      new Check:
        override def isUp: IO[Boolean]            = existsUp(vec, 0)
        override def health: IO[Health]           = isUp.map(Health(_))
        override def discrete: Stream[IO, Health] = mergeDiscrete(vec, _.exists(_.up))

  def allOf(checks: Iterable[Check]): Check =
    val vec = checks.toVector
    if vec.isEmpty then always
    else if vec.size == 1 then vec.head
    else
      new Check:
        override def isUp: IO[Boolean]            = forallUp(vec, 0)
        override def health: IO[Health]           = isUp.map(Health(_))
        override def discrete: Stream[IO, Health] = mergeDiscrete(vec, _.forall(_.up))

  def periodic(period: FiniteDuration)(action: IO[Boolean]): ResourceIO[Check] =
    SignallingRef
      .of[IO, Boolean](false)
      .toResource
      .flatTap: ref =>
        action.attempt
          .map(_.getOrElse(false))
          .flatMap(ref.set)
          .andWait(period)
          .foreverM
          .background
          .void
      .map: ref =>
        new Check:
          override def isUp: IO[Boolean]            = ref.get
          override def health: IO[Health]           = ref.get.map(Health(_))
          override def discrete: Stream[IO, Health] = ref.discrete.map(Health(_))

  private def existsUp(checks: Vector[Check], idx: Int): IO[Boolean] =
    if idx >= checks.size then IO.pure(false)
    else checks(idx).isUp.flatMap(up => if up then IO.pure(true) else existsUp(checks, idx + 1))

  private def forallUp(checks: Vector[Check], idx: Int): IO[Boolean] =
    if idx >= checks.size then IO.pure(true)
    else checks(idx).isUp.flatMap(up => if up then forallUp(checks, idx + 1) else IO.pure(false))

  private def mergeDiscrete(
      checks: Vector[Check],
      combine: Vector[Health] => Boolean
  ): Stream[IO, Health] =
    Stream
      .eval(checks.traverse(_.health))
      .flatMap: initial =>
        Stream
          .eval(Ref.of[IO, Vector[Health]](initial))
          .flatMap: stateRef =>
            val updates = Stream
              .emits(checks.zipWithIndex.map { case (c, idx) => c.discrete.map(idx -> _) })
              .parJoinUnbounded
              .evalMap { case (idx, h) => stateRef.updateAndGet(_.updated(idx, h)).map(hs => Health(combine(hs))) }
            (Stream.emit(Health(combine(initial))) ++ updates).changes
