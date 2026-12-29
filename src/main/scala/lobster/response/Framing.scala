// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import cats.effect.IO
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.RaiseThrowable
import fs2.Stream
import java.io.IOException
import lobster.*

/**
 * One transition table for all readers. A new header always starts a fresh object.
 * Collectors can discard an interrupted prefix. A writer cannot retract it.
 */
private[response] object Framing:
  enum Phase:
    case Idle, Result, Error

  enum Step(val next: Phase):
    case BeginResult extends Step(Phase.Result)
    case BeginError  extends Step(Phase.Error)
    case MoreResult  extends Step(Phase.Result)
    case MoreError   extends Step(Phase.Error)
    case Finish      extends Step(Phase.Idle)
    case Invalid     extends Step(Phase.Idle)

    def starts: Boolean                   = this == BeginResult || this == BeginError
    def interrupts(phase: Phase): Boolean = this == Invalid || (starts && phase != Phase.Idle)

  import Phase.*
  import Step.*
  def step(phase: Phase, frame: ResponseFrame): Step = frame match
    case _: ResponseFrame.Header      => BeginResult
    case _: ResponseFrame.ErrorHeader => BeginError
    case _: ResponseFrame.Body        => if phase == Result then MoreResult else Invalid
    case _: ResponseFrame.ErrorBody   => if phase == Error then MoreError else Invalid
    // Local producers also emit a single terminal frame containing the whole object.
    case _: ResponseFrame.BodyEnd      => if phase == Error then Invalid else Finish
    case _: ResponseFrame.ErrorBodyEnd => if phase == Result then Invalid else Finish

  def invalid   = new IOException("invalid response frame sequence")
  def truncated = new IOException("remote stream ended mid-object")

  final case class Batch[A](chunk: Chunk[ResponseFrame], events: List[A])
  private final case class Cursor[A](phase: Phase, state: A, discarding: Boolean)

  /**
   * The consumer never owns the lifetime of its accumulator. Reset it at both boundaries,
   * including a replacement header, and discard malformed tails until the next boundary.
   * The original chunks remain available to transparent observers.
   */
  def perObject[A, B](input: Stream[IO, ResponseFrame], initial: A)(
      consume: (A, ResponseFrame) => (A, Option[B])
  ): Stream[IO, Batch[B]] =
    val idle = Cursor(Idle, initial, false)
    input.chunks
      .mapAccumulate(idle) { (cursor, chunk) =>
        val events = List.newBuilder[B]
        val next   = chunk.foldLeft(cursor) { (current, frame) =>
          val edge = step(current.phase, frame)
          val base = if edge.starts then idle else current
          if edge == Invalid || base.discarding then
            frame match
              case _: ResponseFrame.BodyEnd | _: ResponseFrame.ErrorBodyEnd => idle
              case _                                                        => Cursor(Idle, initial, true)
          else
            val (state, event) = consume(base.state, frame)
            event.foreach(events += _)
            if edge == Finish then idle else Cursor(edge.next, state, false)
        }
        (next, Batch(chunk, events.result()))
      }
      .map(_._2)

  def checked: Pipe[IO, ResponseFrame, ResponseFrame] = validate[IO](Shape.Multiple)

  def validate[F[_]: RaiseThrowable](shape: Shape): Pipe[F, ResponseFrame, ResponseFrame] =
    def loop(s: Stream[F, ResponseFrame], phase: Phase, finished: Boolean): Pull[F, ResponseFrame, Unit] =
      s.pull.uncons.flatMap:
        case None if phase != Idle => Pull.raiseError[F](truncated)
        case None                  => Pull.done
        case Some(_) if finished   => Pull.raiseError[F](invalid)
        case Some((chunk, tail))   =>
          advance(chunk, phase, shape) match
            case Some(next) => Pull.output(chunk) >> loop(tail, next, shape == Shape.Single && next == Idle)
            case None       => Pull.raiseError[F](invalid)
    in => loop(in, Idle, finished = false).stream

  def advance(chunk: Chunk[ResponseFrame], initial: Phase, shape: Shape = Shape.Multiple): Option[Phase] =
    @scala.annotation.tailrec
    def loop(i: Int, phase: Phase): Option[Phase] =
      if i == chunk.size then Some(phase)
      else
        val edge = step(phase, chunk(i))
        if edge.interrupts(phase) then None
        else if shape == Shape.Single && edge == Finish && i + 1 < chunk.size then None
        else loop(i + 1, edge.next)
    loop(0, initial)
