// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import ResponseStream.Collected
import ResponseStream.Completion
import cats.effect.IO
import fs2.Pull
import fs2.Stream
import lobster.ErrorContext
import lobster.IDContext
import lobster.RequestID
import lobster.ResponseFrame

private[response] object Observe:
  def completions(input: Stream[IO, ResponseFrame]): Stream[IO, Framing.Batch[Completion]] =
    Framing.perObject[Long, Completion](input, 0L) { (size, frame) =>
      val total = size + frame.byteSize
      val event = frame match
        case end: ResponseFrame.BodyEnd      => Some(Completion.Success(end.id, total))
        case end: ResponseFrame.ErrorBodyEnd => Some(Completion.Failure(end.id, end.error))
        case _                               => None
      (total, event)
    }

  private final case class Buffer(size: Long, id: Option[RequestID], frames: Vector[ResponseFrame])

  def successful(input: Stream[IO, ResponseFrame], limit: Long): Stream[IO, Framing.Batch[Collected]] =
    // None releases the buffer and suppresses the rest of this object.
    Framing.perObject[Option[Buffer], Collected](input, Some(Buffer(0L, None, Vector.empty))) { (state, frame) =>
      val next = state.flatMap { base =>
        val size = base.size + frame.byteSize
        val id   = frame match
          case ResponseFrame.Header(_, c: IDContext.Found)     => Some(c.value)
          case ResponseFrame.Body(_, c: IDContext.Found)       => Some(c.value)
          case ResponseFrame.BodyEnd(_, c: IDContext.Found, _) => Some(c.value)
          case _                                               => None
        val consistent = base.id.forall(prev => id.forall(_ == prev))
        Option.when(!frame.isError && consistent && size <= limit && size <= Int.MaxValue)(
          Buffer(size, id.orElse(base.id), base.frames :+ frame)
        )
      }
      val hit = frame match
        case ResponseFrame.BodyEnd(_, ctx: IDContext.Found, meta) =>
          next.filter(b => ctx.isValidFor(b.size.toInt)).map(b => new Collected(b.frames, ctx, meta))
        case _ => None
      (next, hit)
    }

  def request(
      input: Stream[IO, ResponseFrame],
      isFailure: ErrorContext => Boolean,
      done: (Option[Long], Boolean) => IO[Unit],
      failed: IO[Unit]
  ): Stream[IO, ResponseFrame] =
    def loop(s: Stream[IO, ResponseFrame], first: Option[Long], bad: Boolean): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons.flatMap:
        case None                                 => Pull.eval(done(first, bad))
        case Some((chunk, tail)) if chunk.isEmpty => loop(tail, first, bad)
        case Some((chunk, tail))                  =>
          val next = bad || chunk.exists {
            case ResponseFrame.ErrorBodyEnd(_, _, err) => isFailure(err)
            case _                                     => false
          }
          first match
            case Some(_) => Pull.output(chunk) >> loop(tail, first, next)
            case None => Pull.eval(IO.monotonic).flatMap(t => Pull.output(chunk) >> loop(tail, Some(t.toNanos), next))
    loop(input, None, false).handleErrorWith(e => Pull.eval(failed) >> Pull.raiseError[IO](e)).stream
