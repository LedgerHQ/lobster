// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import ResponseStream.Collected
import ResponseStream.Completion
import ResponseStream.RequestOutcome
import cats.effect.IO
import cats.effect.Resource
import fs2.Pull
import fs2.Stream
import lobster.ErrorContext
import lobster.IDContext
import lobster.RequestID
import lobster.ResponseFrame
import scala.concurrent.duration.FiniteDuration

private[response] object Observe:
  def completions(input: Stream[IO, ResponseFrame]): Stream[IO, ResponseStream.Batch[Completion]] =
    ResponseStream.perObject[Long, Completion](input, 0L) { (size, frame) =>
      val total = size + frame.byteSize
      val event = frame match
        case end: ResponseFrame.BodyEnd      => Some(Completion.Success(end.id, total))
        case end: ResponseFrame.ErrorBodyEnd => Some(Completion.Failure(end.id, end.error))
        case _                               => None
      (total, event)
    }

  private final case class Buffer(size: Long, id: Option[RequestID], frames: Vector[ResponseFrame])

  def successful(input: Stream[IO, ResponseFrame], limit: Long): Stream[IO, ResponseStream.Batch[Collected]] =
    // None releases the buffer and suppresses the rest of this object.
    ResponseStream.perObject[Option[Buffer], Collected](input, Some(Buffer(0L, None, Vector.empty))) { (state, frame) =>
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
      input: => Stream[IO, ResponseFrame],
      isFailure: ErrorContext => Boolean,
      start: IO[Unit],
      finish: RequestOutcome => IO[Unit]
  ): Stream[IO, ResponseFrame] =
    import RequestOutcome.*
    import ResponseStream.Phase
    // Only a clean end between objects can promote the default failure to a success.
    val lease = Resource.makeCase(start *> IO.ref[RequestOutcome](Failed)) { (outcome, exit) =>
      exit match
        case Resource.ExitCase.Canceled   => finish(Canceled)
        case Resource.ExitCase.Errored(_) => finish(Failed)
        case Resource.ExitCase.Succeeded  => outcome.get.flatMap(finish)
    }
    Stream.resource(lease).flatMap { outcome =>
      Stream.eval(IO.monotonic).flatMap { began =>
        def loop(s: Stream[IO, ResponseFrame], phase: Phase, first: Option[FiniteDuration])
            : Pull[IO, ResponseFrame, Unit] =
          s.pull.uncons.flatMap:
            case None if phase != Phase.Idle => Pull.done
            case None => Pull.eval(first.fold(IO.monotonic)(IO.pure).flatMap(t => outcome.set(Succeeded(t - began))))
            case Some((chunk, tail)) =>
              val failed = chunk.exists {
                case ResponseFrame.ErrorBodyEnd(_, _, err) => isFailure(err)
                case _                                     => false
              }
              val next = phase.advance(chunk)
              if failed || next == Phase.Invalid then Pull.output(chunk) >> tail.pull.echo
              else if first.isDefined || chunk.isEmpty then Pull.output(chunk) >> loop(tail, next, first)
              else Pull.eval(IO.monotonic).flatMap(t => Pull.output(chunk) >> loop(tail, next, Some(t)))
        loop(input, Phase.Idle, None).stream
      }
    }
