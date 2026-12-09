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
import scala.concurrent.duration.FiniteDuration

/**
 * Health check algebra separating the hot path ([[isUp]], called on every routed request)
 * from the cold path ([[status]] and [[discrete]], used by admin endpoints, metrics, and
 * background ranking).
 */
trait Check:
  /**
   * Hot path: O(1) or short-circuiting, zero AST allocations.
   */
  def isUp: IO[Boolean]

  /**
   * Cold path: full [[RemoteStatus]] AST snapshot.
   */
  def status: IO[RemoteStatus]

  /**
   * Coarse-grained stream of [[RemoteStatus]] changes.
   */
  def discrete: Stream[IO, RemoteStatus]

  final def ||(other: Check): Check = Check.anyOf(List(this, other))
  final def &&(other: Check): Check = Check.allOf(List(this, other))

object Check:
  private final case class ProbeState(up: Boolean, status: RemoteStatus)

  val always: Check = constant(RemoteStatus.alwaysEnabled)
  val never: Check  = constant(RemoteStatus.alwaysDisabled)

  def constant(s: RemoteStatus): Check = new Check:
    private val upIO: IO[Boolean]          = IO.pure(Check.isUp(s))
    private val statusIO: IO[RemoteStatus] = IO.pure(s)

    override def isUp: IO[Boolean]                  = upIO
    override def status: IO[RemoteStatus]           = statusIO
    override def discrete: Stream[IO, RemoteStatus] = Stream.emit(s)

  def apply(value: Boolean): Check =
    if value then always else never

  def named(name: String, child: Check): Check = new Check:
    override def isUp: IO[Boolean]                  = child.isUp
    override def status: IO[RemoteStatus]           = child.status.map(RemoteStatus.Named(name, _))
    override def discrete: Stream[IO, RemoteStatus] = child.discrete.map(RemoteStatus.Named(name, _))

  def anyOf(checks: Iterable[Check]): Check =
    val vec = checks.toVector
    if vec.isEmpty then never
    else if vec.size == 1 then vec.head
    else
      new Check:
        override def isUp: IO[Boolean]                  = existsUp(vec, 0)
        override def status: IO[RemoteStatus]           = vec.traverse(_.status).map(combineAny)
        override def discrete: Stream[IO, RemoteStatus] = mergeDiscrete(vec, combineAny)

  def allOf(checks: Iterable[Check]): Check =
    val vec = checks.toVector
    if vec.isEmpty then always
    else if vec.size == 1 then vec.head
    else
      new Check:
        override def isUp: IO[Boolean]                  = forallUp(vec, 0)
        override def status: IO[RemoteStatus]           = vec.traverse(_.status).map(combineAll)
        override def discrete: Stream[IO, RemoteStatus] = mergeDiscrete(vec, combineAll)

  def periodic(period: FiniteDuration)(action: IO[Boolean]): ResourceIO[Check] =
    SignallingRef
      .of[IO, ProbeState](ProbeState(up = false, RemoteStatus.probe(up = false)))
      .toResource
      .flatTap: ref =>
        (for
          res <- action.attempt
          now <- Clock[IO].realTimeInstant
          up = res.getOrElse(false)
          _ <- ref.set(ProbeState(up, RemoteStatus.probe(up, Some(now))))
        yield ())
          .andWait(period)
          .foreverM
          .background
          .void
      .map: ref =>
        new Check:
          override def isUp: IO[Boolean]                  = ref.get.map(_.up)
          override def status: IO[RemoteStatus]           = ref.get.map(_.status)
          override def discrete: Stream[IO, RemoteStatus] = ref.discrete.map(_.status)

  /**
   * Hard liveness & circuit-breaker decision used by `/admin/probes/health`, `LoadBalancer`,
   * `Failover`, `Fallback`, `SmartRouter`, and `Flowchart`.
   */
  def isUp(status: RemoteStatus): Boolean = status match
    case RemoteStatus.Leaf(liveness, _, breaker) =>
      val live = liveness match
        case Liveness.AlwaysEnabled  => true
        case Liveness.AlwaysDisabled => false
        case Liveness.Probe(up, _)   => up
      val breakerAllows = breaker match
        case Some(_: BreakerState.Open) => false
        case _                          => true
      live && breakerAllows
    case RemoteStatus.Named(_, child) => isUp(child)
    case RemoteStatus.All(children)   => children.forall(isUp)
    case RemoteStatus.Any(children)   => children.exists(isUp)

  private def existsUp(checks: Vector[Check], idx: Int): IO[Boolean] =
    if idx >= checks.size then IO.pure(false)
    else checks(idx).isUp.flatMap(up => if up then IO.pure(true) else existsUp(checks, idx + 1))

  private def forallUp(checks: Vector[Check], idx: Int): IO[Boolean] =
    if idx >= checks.size then IO.pure(true)
    else checks(idx).isUp.flatMap(up => if up then forallUp(checks, idx + 1) else IO.pure(false))

  private def combineAny(statuses: Vector[RemoteStatus]): RemoteStatus =
    val flat = List.newBuilder[RemoteStatus]
    statuses.foreach:
      case RemoteStatus.Leaf(Liveness.AlwaysDisabled, None, None) => ()
      case RemoteStatus.Any(cs)                                   => flat ++= cs
      case other                                                  => flat += other
    flat.result() match
      case Nil      => RemoteStatus.alwaysDisabled
      case s :: Nil => s
      case many     => RemoteStatus.Any(many)

  private def combineAll(statuses: Vector[RemoteStatus]): RemoteStatus =
    val flat = List.newBuilder[RemoteStatus]
    statuses.foreach:
      case RemoteStatus.Leaf(Liveness.AlwaysEnabled, None, None) => ()
      case RemoteStatus.All(cs)                                  => flat ++= cs
      case other                                                 => flat += other
    flat.result() match
      case Nil      => RemoteStatus.alwaysEnabled
      case s :: Nil => s
      case many     => RemoteStatus.All(many)

  private def mergeDiscrete(
      checks: Vector[Check],
      combine: Vector[RemoteStatus] => RemoteStatus
  ): Stream[IO, RemoteStatus] =
    Stream
      .eval(checks.traverse(_.status))
      .flatMap: initial =>
        Stream
          .eval(Ref.of[IO, Vector[RemoteStatus]](initial))
          .flatMap: stateRef =>
            val updates = Stream
              .emits(checks.zipWithIndex.map { case (c, idx) => c.discrete.map(idx -> _) })
              .parJoinUnbounded
              .evalMap { case (idx, s) => stateRef.updateAndGet(_.updated(idx, s)).map(combine) }
            (Stream.emit(combine(initial)) ++ updates).changes
