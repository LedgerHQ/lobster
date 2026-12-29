// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import cats.effect.IO
import cats.effect.Resource
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.RaiseThrowable
import fs2.Stream
import java.io.IOException
import lobster.ErrorContext
import lobster.ErrorSource
import lobster.IDContext
import lobster.JrpcError
import lobster.RequestID
import lobster.ResponseFrame
import lobster.Shape
import lobster.Version
import scala.concurrent.duration.FiniteDuration

/**
 * Only the protocol package may construct or inspect a stream of individual frames.
 */
type ResponseStream = ResponseStream.Value

object ResponseStream:
  opaque type Value = Stream[IO, ResponseFrame]
  private[response] def wrap(s: Stream[IO, ResponseFrame]): Value = s
  private[response] def raw(s: Value): Stream[IO, ResponseFrame]  = s

  // Compose effects with IO and Resource. Only the final continuation produces responses.
  extension [A](effect: IO[A]) def respond(f: A => ResponseStream): ResponseStream = Stream.eval(effect).flatMap(f)

  extension [A](resource: Resource[IO, A])
    def respond(f: A => ResponseStream): ResponseStream = Stream.resource(resource).flatMap(f)

  extension (effect: IO[Unit]) def thenRespond(next: => ResponseStream): ResponseStream = Stream.exec(effect) ++ next

  extension (condition: IO[Boolean])
    def ifResponse(yes: => ResponseStream, no: => ResponseStream): ResponseStream =
      condition.respond(ok => if ok then yes else no)

  enum RequestOutcome:
    case Succeeded(ttfb: FiniteDuration)
    case Failed, Canceled

  enum Completion:
    case Success(id: IDContext.Final, bytes: Long)
    case Failure(id: IDContext.Final, error: ErrorContext)

  final class Collected private[response] (
      private[response] val frames: Vector[ResponseFrame],
      val id: IDContext.Found,
      val metadata: Option[Chunk[Byte]]
  ):
    def bytes: Array[Byte]                        = Chunk.concat(frames.map(_.bytes)).toArray
    def replay(target: RequestID): ResponseStream =
      Stream.emits(frames).through(rewriteId[IO](id.value, target))

  val empty: ResponseStream = Stream.empty

  def decode(bytes: Stream[IO, Byte], version: Version, metadata: Option[Chunk[Byte]]): ResponseStream =
    val decoded = bytes.through(streams.decode)
    val patched = if version == Version.V1 then decoded.map(ProtocolV1.patch) else decoded
    metadata.fold(patched) { meta =>
      patched.map {
        case end: ResponseFrame.BodyEnd => end.copy(metadata = Some(meta))
        case f                          => f
      }
    }

  def errors(ids: List[RequestID], error: JrpcError, source: ErrorSource): ResponseStream =
    Stream.emits(ids.map(ResponseFrame.errorResponse(_, error, source)))

  def errors(ids: List[RequestID], error: JrpcError): ResponseStream =
    errors(ids, error, ErrorSource.Lobster(error.message))

  def stored(id: RequestID, bytes: Array[Byte], bounds: (Int, Int), metadata: Option[Chunk[Byte]]): ResponseStream =
    Stream.chunk(ResponseFrame.withId(bytes, bounds, id, metadata))

  // A terminal frame can be a whole response. Never let it close another producer's prefix.
  private[response] def checked(s: Stream[IO, ResponseFrame]): Stream[IO, ResponseFrame] =
    s.through(validate[IO](Shape.Multiple))

  def concat(all: List[ResponseStream]): ResponseStream = Stream.emits(all).flatMap(checked)

  def merge(all: List[ResponseStream]): ResponseStream = all match
    case Nil        => empty
    case one :: Nil => one
    case many       =>
      Semaphore[IO](1).respond { sem =>
        Stream.emits(many).map(_.through(synchronize(sem))).parJoinUnbounded
      }

  extension (self: Value)
    def ++(next: => ResponseStream): ResponseStream = checked(self) ++ next

    def drain: IO[Unit] = self.compile.drain

    def onFinalize(release: IO[Unit]): ResponseStream = self.onFinalize(release)

    def lastSuccessful: IO[Boolean] = checked(self)
      .collect {
        case _: ResponseFrame.BodyEnd      => true
        case _: ResponseFrame.ErrorBodyEnd => false
      }
      .compile
      .last
      .map(_.getOrElse(false))

    def ifEmpty(fallback: => ResponseStream): ResponseStream = self.pull.uncons.flatMap {
      case Some((chunk, tail)) => Pull.output(chunk) >> tail.pull.echo
      case None                => raw(fallback).pull.echo
    }.stream

    def withErrorSource(source: ErrorSource): ResponseStream = self.map {
      case f: ResponseFrame.ErrorHeader  => f.copy(error = f.error.copy(source = source))
      case f: ResponseFrame.ErrorBody    => f.copy(error = f.error.copy(source = source))
      case f: ResponseFrame.ErrorBodyEnd => f.copy(error = f.error.copy(source = source))
      case other                         => other
    }

    def encode(shape: Shape): Stream[IO, Chunk[Byte]] =
      checked(self).through(streams.encode(shape))

    def recoverBetweenObjects(f: (Throwable, Set[RequestID]) => ResponseStream): ResponseStream =
      self.through(streams.recoverBetweenObjects(f))

    def observeCompleted(f: Completion => IO[Unit]): ResponseStream =
      tapEvents(Observe.completions(self))(f)

    def collectSuccessful(limit: Long): IO[Map[RequestID, Collected]] =
      Observe
        .successful(self, limit)
        .flatMap(b => Stream.emits(b.events))
        .map(c => c.id.value -> c)
        .compile
        .to(Map)

    def tapSuccessful(limit: Long)(f: Collected => IO[Unit]): ResponseStream =
      tapEvents(Observe.successful(self, limit))(f)

    def recoverErrors(req: lobster.RPCRequest, eligible: ErrorContext => Boolean)(
        retry: lobster.RequestBody => ResponseStream
    ): ResponseStream = Retry(self, req, eligible, body => checked(retry(body)))

  extension (self: => Value)
    /**
     * Pair each successful start with one outcome, even on stream failure or cancellation.
     */
    def observeRequest(isFailure: ErrorContext => Boolean, start: IO[Unit] = IO.unit)(
        finish: RequestOutcome => IO[Unit]
    ): ResponseStream = Observe.request(self, isFailure, start, finish)

  private def tapEvents[A](batches: Stream[IO, Batch[A]])(f: A => IO[Unit]): ResponseStream =
    batches.evalTap(_.events.traverse_(f)).flatMap(b => Stream.chunk(b.chunk))

  private[response] enum Phase:
    case Idle, Result, Error, Invalid

    def step(frame: ResponseFrame): Phase = frame match
      case _: ResponseFrame.Header if this == Idle      => Result
      case _: ResponseFrame.ErrorHeader if this == Idle => Error
      case _: ResponseFrame.Body if this == Result      => Result
      case _: ResponseFrame.ErrorBody if this == Error  => Error
      // Local producers may emit a complete object in a single terminal frame.
      case _: ResponseFrame.BodyEnd if this == Idle || this == Result     => Idle
      case _: ResponseFrame.ErrorBodyEnd if this == Idle || this == Error => Idle
      case _                                                              => Invalid

    def advance(chunk: Chunk[ResponseFrame], shape: Shape = Shape.Multiple): Phase =
      @scala.annotation.tailrec
      def loop(i: Int, phase: Phase): Phase =
        if i == chunk.size || phase == Invalid then phase
        else
          val next = phase.step(chunk(i))
          if shape == Shape.Single && next == Idle && i + 1 < chunk.size then Invalid
          else loop(i + 1, next)
      loop(0, this)

  private[response] def invalid   = new IOException("invalid response frame sequence")
  private[response] def truncated = new IOException("remote stream ended mid-object")

  private[response] def validate[F[_]: RaiseThrowable](shape: Shape): Pipe[F, ResponseFrame, ResponseFrame] =
    def loop(s: Stream[F, ResponseFrame], phase: Phase, finished: Boolean): Pull[F, ResponseFrame, Unit] =
      s.pull.uncons.flatMap:
        case None if phase != Phase.Idle => Pull.raiseError[F](truncated)
        case None                        => Pull.done
        case Some(_) if finished         => Pull.raiseError[F](invalid)
        case Some((chunk, tail))         =>
          phase.advance(chunk, shape) match
            case Phase.Invalid => Pull.raiseError[F](invalid)
            case next          => Pull.output(chunk) >> loop(tail, next, shape == Shape.Single && next == Phase.Idle)
    in => loop(in, Phase.Idle, finished = false).stream

  private[response] final case class Batch[A](chunk: Chunk[ResponseFrame], events: List[A])
  private final case class Cursor[A](phase: Phase, state: A)

  // Observers can discard a broken prefix on a new header. Writers cannot retract bytes already sent.
  private[response] def perObject[A, B](input: Stream[IO, ResponseFrame], initial: A)(
      consume: (A, ResponseFrame) => (A, Option[B])
  ): Stream[IO, Batch[B]] =
    val idle = Cursor(Phase.Idle, initial)
    input.chunks
      .mapAccumulate(idle) { (cursor, chunk) =>
        val events = List.newBuilder[B]
        val next   = chunk.foldLeft(cursor) { (current, frame) =>
          val base = frame match
            case _: ResponseFrame.Header | _: ResponseFrame.ErrorHeader => idle
            case _                                                      => current
          base.phase.step(frame) match
            case Phase.Invalid =>
              frame match
                case _: ResponseFrame.BodyEnd | _: ResponseFrame.ErrorBodyEnd => idle
                case _                                                        => Cursor(Phase.Invalid, initial)
            case phase =>
              val (state, event) = consume(base.state, frame)
              event.foreach(events += _)
              if phase == Phase.Idle then idle else Cursor(phase, state)
        }
        (next, Batch(chunk, events.result()))
      }
      .map(_._2)
