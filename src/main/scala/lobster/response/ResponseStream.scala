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
import lobster.RequestBody
import lobster.RequestID
import lobster.ResponseFrame
import lobster.RPCRequest
import lobster.Shape
import lobster.Version
import lobster.WireRequest
import lobster.response.streams.groupAdjacentWhen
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
    val patched = if version == Version.V1 then decoded.map(streams.patchV1) else decoded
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
  private def checked(s: Value): Value =
    s.through(validate[IO](Shape.Multiple))

  def concat(all: List[ResponseStream]): ResponseStream = Stream.emits(all).flatMap(checked)

  def merge(all: List[ResponseStream]): ResponseStream = all match
    case Nil        => empty
    case one :: Nil => one
    case many       =>
      Semaphore[IO](1).respond { sem =>
        Stream.emits(many).map(_.through(synchronize(sem))).parJoinUnbounded
      }

  // Keep the permit until the last frame, even if an object spans several chunks.
  private[response] def synchronize(sem: Semaphore[IO]): Pipe[IO, ResponseFrame, ResponseFrame] = stream =>
    Stream.eval(IO.ref(false)).flatMap { held =>
      val acquire = IO.uncancelable(poll => poll(sem.acquire) *> held.set(true))
      val release = IO.uncancelable(_ => held.getAndSet(false).flatMap(wasHeld => IO.whenA(wasHeld)(sem.release)))
      def process(chunk: Chunk[ResponseFrame], idx: Int, phase: Phase): Pull[IO, ResponseFrame, Phase] =
        if idx == chunk.size then Pull.pure(phase)
        else
          val frame = chunk(idx)
          val next  = phase.step(frame)
          if next == Phase.Invalid then Pull.raiseError[IO](invalid)
          else
            val before = if phase == Phase.Idle then Pull.eval(acquire) else Pull.done
            val after  = if next == Phase.Idle then Pull.eval(release) else Pull.done
            before >> Pull.output1(frame) >> after >> process(chunk, idx + 1, next)
      def go(s: Value, phase: Phase): Pull[IO, ResponseFrame, Unit] =
        s.pull.uncons.flatMap:
          case None if phase != Phase.Idle => Pull.raiseError[IO](truncated)
          case None                        => Pull.done
          case Some((chunk, rest)) if phase == Phase.Idle && phase.advance(chunk) == Phase.Idle =>
            Pull.eval(acquire) >> Pull.output(chunk) >> Pull.eval(release) >> go(rest, Phase.Idle)
          case Some((chunk, rest)) => process(chunk, 0, phase).flatMap(next => go(rest, next))
      go(stream, Phase.Idle).stream.onFinalize(release)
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
      val batches = perObject[Long, Completion](self, 0L) { (size, frame) =>
        val total = size + frame.byteSize
        val event = frame match
          case end: ResponseFrame.BodyEnd      => Some(Completion.Success(end.id, total))
          case end: ResponseFrame.ErrorBodyEnd => Some(Completion.Failure(end.id, end.error))
          case _                               => None
        (total, event)
      }
      tapEvents(batches)(f)

    def collectSuccessful(limit: Long): IO[Map[RequestID, Collected]] =
      successful(limit)
        .flatMap(b => Stream.emits(b.events))
        .map(c => c.id.value -> c)
        .compile
        .to(Map)

    def tapSuccessful(limit: Long)(f: Collected => IO[Unit]): ResponseStream =
      tapEvents(successful(limit))(f)

    private def successful(limit: Long): Stream[IO, Batch[Collected]] =
      // None releases the buffer and suppresses the rest of this object.
      perObject[Option[Buffer], Collected](self, Some(Buffer(0L, None, Vector.empty))) { (state, frame) =>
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

    def recoverErrors(req: RPCRequest, eligible: ErrorContext => Boolean)(
        retry: RequestBody => ResponseStream
    ): ResponseStream =
      type Decision = Either[Chunk[ResponseFrame], WireRequest]
      // Hold at most one candidate error until its ID arrives. Never retry after forwarding a byte.
      val decisions = perObject[Option[Vector[ResponseFrame]], Decision](checked(self), Some(Vector.empty)) {
        (held, frame) =>
          (held, frame) match
            case (Some(_), ResponseFrame.ErrorHeader(_, err)) if eligible(err) => (Some(Vector(frame)), None)
            case (Some(prefix), _: ResponseFrame.ErrorBody)                    => (Some(prefix :+ frame), None)
            case (Some(prefix), ResponseFrame.ErrorBodyEnd(_, id, err))        =>
              val wire = id match
                case c: IDContext.Found if eligible(err) => req.byID.get(c.value)
                case _                                   => None
              (None, Some(wire.toRight(Chunk.from(prefix :+ frame))))
            case _ => (None, Some(Left(Chunk.singleton(frame))))
      }.flatMap(batch => Stream.emits(batch.events))

      decisions.groupAdjacentWhen(_.isRight).chunks.flatMap { chunk =>
        if chunk.forall(_.isLeft) then Stream.chunk(chunk.collect { case Left(Left(fs)) => fs }.flatMap(identity))
        else
          Stream.chunk(chunk).flatMap {
            case Left(Left(frames)) => Stream.chunk(frames)
            case Left(Right(wire))  => checked(retry(RequestBody.single(wire)))
            case Right(group)       =>
              val calls = group.collect { case Right(wire) => wire }
              checked(retry(if calls.size == 1 then RequestBody.single(calls(0)) else RequestBody.fromChunk(calls)))
          }
      }

  extension (self: => Value)
    /**
     * Pair each successful start with one outcome, even on stream failure or cancellation.
     */
    def observeRequest(isFailure: ErrorContext => Boolean, start: IO[Unit] = IO.unit)(
        finish: RequestOutcome => IO[Unit]
    ): ResponseStream =
      import RequestOutcome.*
      // Only a clean end between objects can promote the default failure to a success.
      val lease = Resource.makeCase(start *> IO.ref[RequestOutcome](Failed)) { (outcome, exit) =>
        exit match
          case Resource.ExitCase.Canceled   => finish(Canceled)
          case Resource.ExitCase.Errored(_) => finish(Failed)
          case Resource.ExitCase.Succeeded  => outcome.get.flatMap(finish)
      }
      lease.respond { outcome =>
        IO.monotonic.respond { began =>
          def loop(s: Value, phase: Phase, first: Option[FiniteDuration]): Pull[IO, ResponseFrame, Unit] =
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
          loop(self, Phase.Idle, None).stream
        }
      }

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

  private final case class Buffer(size: Long, id: Option[RequestID], frames: Vector[ResponseFrame])
  private final case class Batch[A](chunk: Chunk[ResponseFrame], events: List[A])
  private final case class Cursor[A](phase: Phase, state: A)

  // Observers can discard a broken prefix on a new header. Writers cannot retract bytes already sent.
  private def perObject[A, B](input: Value, initial: A)(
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
