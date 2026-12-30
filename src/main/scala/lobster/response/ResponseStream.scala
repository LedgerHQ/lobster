// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Resource
import cats.effect.std.Semaphore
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
import lobster.ResponseBufferLimit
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

  // The decoder splits even a complete object before its closing brace. Rejoin adjacent
  // slices as a view and let FS2 keep unrelated fragments in a queue until a copy is needed.
  private[response] def appendBytes(left: Chunk[Byte], right: Chunk[Byte]): Chunk[Byte] =
    (left, right) match
      case (Chunk.ArraySlice(a, start, size), Chunk.ArraySlice(b, offset, length))
          if (a eq b) && start + size == offset =>
        Chunk.ArraySlice(a, start, size + length)
      case _ => left ++ right

  private[response] def frameBytes(frames: Vector[ResponseFrame]): Chunk[Byte] =
    frames.foldLeft(Chunk.empty[Byte])((acc, frame) => appendBytes(acc, frame.bytes))

  // Only a whole array can be retained without pinning unrelated objects from a batch.
  private[response] def cacheBytes(frames: Vector[ResponseFrame]): Array[Byte] =
    frameBytes(frames).compact.values

  final class Collected private[response] (
      private[response] val frames: Vector[ResponseFrame],
      val id: IDContext.Found,
      val metadata: Option[Chunk[Byte]]
  ):
    /**
     * Read-only: the array can be shared with replay and the original response.
     */
    def bytes: Array[Byte]                        = cacheBytes(frames)
    def replay(target: RequestID): ResponseStream =
      Stream.emits(frames).through(rewriteId[IO](id.value, target))

  val empty: ResponseStream = Stream.empty

  def defer(next: => ResponseStream): ResponseStream = Stream.suspend(next)

  def decode(
      bytes: Stream[IO, Byte],
      version: Version,
      metadata: Option[Chunk[Byte]],
      bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default
  ): ResponseStream =
    bytes.through(streams.decodeResponse(version, metadata, bufferLimit))

  def errors(ids: List[RequestID], error: JrpcError, source: ErrorSource): ResponseStream =
    Stream.emits(ids.map(ResponseFrame.errorResponse(_, error, source)))

  def errors(ids: List[RequestID], error: JrpcError): ResponseStream =
    errors(ids, error, ErrorSource.Lobster(error.message))

  def withId(id: RequestID, bytes: Array[Byte], bounds: (Int, Int), metadata: Option[Chunk[Byte]]): ResponseStream =
    if !IDContext.validBounds(bounds._1, bounds._2, bytes.length) then Stream.raiseError[IO](invalid)
    else Stream.chunk(ResponseFrame.withId(bytes, bounds, id, metadata))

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
      val input = if shape == Shape.Single then self.ifEmpty(Stream.raiseError[IO](incomplete)) else self
      input.through(validate[IO](shape)).through(streams.encode(shape))

    def recoverBetweenObjects(request: RequestBody)(f: (Throwable, List[RequestID]) => ResponseStream): ResponseStream =
      self.through(streams.recoverBetweenObjects(request)(f))

    def completions: Stream[IO, Completion] = events(checked(self).completed)

    def observeCompleted(f: Completion => IO[Unit]): ResponseStream = tapEvents(completed)(f)

    private def completed: Stream[IO, Batch[Completion]] =
      perObject[Long, Completion](self, 0L) { (size, frame) =>
        val total = size + frame.byteSize
        val event = frame match
          case end: ResponseFrame.BodyEnd      => Some(Completion.Success(end.id, total))
          case end: ResponseFrame.ErrorBodyEnd => Some(Completion.Failure(end.id, end.error))
          case _                               => None
        (total, event)
      }

    def collectSuccessful(limit: Long): Stream[IO, Collected] = events(successful(limit))

    def tapSuccessful(limit: Long)(f: Collected => IO[Unit]): ResponseStream =
      tapEvents(successful(limit))(f)

    // One cursor per batch key: a second cursor waiting for the merge permit would pin the entire replay chain.
    def replayForDuplicates(
        original: RequestID,
        duplicates: List[RequestID],
        limit: ResponseBufferLimit
    )(onOverflow: => ResponseStream): ResponseStream =
      if duplicates.isEmpty then self
      else
        val batches =
          perObject[Option[Buffer], Option[Buffer]](self.through(validate[IO](Shape.Single)), Some(Buffer.empty)) {
            (held, frame) =>
              val next = held.flatMap { b =>
                val size = b.size + frame.byteSize
                Option.when(size <= limit.bytes)(b.copy(size = size, frames = b.frames :+ frame))
              }
              frame match
                case _: ResponseFrame.BodyEnd | _: ResponseFrame.ErrorBodyEnd => (next, Some(next))
                case _                                                        => (next, None)
          }
        batches.flatMap { batch =>
          Stream.chunk(batch.chunk) ++ Stream.emits(batch.events).flatMap {
            case Event(_, Some(buffer)) =>
              Stream
                .emits(duplicates)
                .flatMap(id => Stream.emits(buffer.frames).through(rewriteId[IO](original, id, limit)))
            case Event(_, None) => onOverflow
          }
        }

    private def successful(limit: Long): Stream[IO, Batch[Collected]] =
      // None releases the buffer and suppresses the rest of this object.
      perObject[Option[Buffer], Collected](self, Some(Buffer.empty)) { (state, frame) =>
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

    /**
     * Hold only candidate errors. Once any bytes are forwarded, the whole object passes through.
     */
    def replaceAdjacentErrors[A](eligible: ErrorContext => Boolean, maxBytes: Long)(
        select: (IDContext.Final, ErrorContext) => Option[A]
    )(replace: NonEmptyList[A] => ResponseStream): ResponseStream =
      val batches = perObject[Option[Buffer], Either[Chunk[ResponseFrame], A]](checked(self), Some(Buffer.empty)) {
        (held, frame) =>
          def forward = (None, Some(Left(Chunk.singleton(frame))))
          held match
            case Some(prefix) if frame.isError =>
              val size     = prefix.size + frame.byteSize
              def original = Chunk.from(prefix.frames :+ frame)
              frame match
                case ResponseFrame.ErrorHeader(_, err) if !eligible(err) => forward
                case _ if size > maxBytes                                => (None, Some(Left(original)))
                case ResponseFrame.ErrorBodyEnd(_, id, err)              =>
                  val selected = if eligible(err) then select(id, err) else None
                  (None, Some(selected.toRight(original)))
                case _ => (Some(prefix.copy(size = size, frames = prefix.frames :+ frame)), None)
            case _ => forward
      }
      streams.groupAdjacentRight(events(batches)).flatMap {
        case Left(parts)   => Stream.chunk(parts.flatMap(identity))
        case Right(values) => checked(replace(values))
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
              case None =>
                first match
                  case Some(t) if phase == Phase.Idle => Pull.eval(outcome.set(Succeeded(t - began)))
                  case _                              => Pull.done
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

  private def events[A](batches: Stream[IO, Batch[A]]): Stream[IO, A] =
    batches.flatMap(b => Stream.emits(b.events).map(_.value))

  private def tapEvents[A](batches: Stream[IO, Batch[A]])(f: A => IO[Unit]): ResponseStream =
    batches.flatMap { batch =>
      // Keep the original chunk on success. A later observer cannot retract a completed prefix.
      def run(rest: List[Event[A]], committed: Int): Pull[IO, ResponseFrame, Unit] = rest match
        case Nil           => Pull.output(batch.chunk)
        case event :: tail =>
          Pull.eval(IO.defer(f(event.value)).attempt).flatMap {
            case Right(_) => run(tail, event.end)
            case Left(e)  => Pull.output(batch.chunk.take(committed)) >> Pull.raiseError[IO](e)
          }
      run(batch.events, 0).stream
    }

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

  private[response] def invalid    = new IOException("invalid response frame sequence")
  private[response] def truncated  = new IOException("remote stream ended mid-object")
  private[response] def incomplete = new IOException("remote stream ended before all responses arrived")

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
  private object Buffer:
    val empty = Buffer(0L, None, Vector.empty)
  private final case class Event[A](end: Int, value: A)
  private final case class Batch[A](chunk: Chunk[ResponseFrame], events: List[Event[A]])
  private final case class Cursor[A](phase: Phase, state: A)

  // Observers can discard a broken prefix on a new header. Writers cannot retract bytes already sent.
  private def perObject[A, B](input: Value, initial: A)(
      consume: (A, ResponseFrame) => (A, Option[B])
  ): Stream[IO, Batch[B]] =
    val idle = Cursor(Phase.Idle, initial)
    input.chunks
      .mapAccumulate(idle) { (cursor, chunk) =>
        val events = List.newBuilder[Event[B]]
        val next   = (0 until chunk.size).foldLeft(cursor) { (current, i) =>
          val frame = chunk(i)
          val base  = frame match
            case _: ResponseFrame.Header | _: ResponseFrame.ErrorHeader => idle
            case _                                                      => current
          base.phase.step(frame) match
            case Phase.Invalid =>
              frame match
                case _: ResponseFrame.BodyEnd | _: ResponseFrame.ErrorBodyEnd => idle
                case _                                                        => Cursor(Phase.Invalid, initial)
            case phase =>
              val (state, event) = consume(base.state, frame)
              event.foreach(value => events += Event(i + 1, value))
              if phase == Phase.Idle then idle else Cursor(phase, state)
        }
        (next, Batch(chunk, events.result()))
      }
      .map(_._2)
