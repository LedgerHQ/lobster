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

  // One outcome per request, even when the request contains several JSON-RPC calls.
  enum RequestOutcome:
    case Succeeded(ttfb: FiniteDuration)
    case Failed, Canceled

  enum Completion:
    case Success(id: IDContext.Final, bytes: Long)
    case Failure(id: IDContext.Final, error: ErrorContext)

  final class Collected private[response] (
      private[response] val frames: Vector[ResponseFrame],
      val id: IDContext.Found
  ):
    def upstream: Option[String] = frames.headOption.flatMap(_.upstreamName)

    def materialize: Option[Materialized] = CacheBody(frameBytes(frames), id).map(Materialized(_, upstream))

    /**
     * Read-only: the array can be shared with replay and the original response.
     */
    def bytes: Array[Byte] = cacheBytes(frames)
    def replay(target: RequestID, bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default): ResponseStream =
      Stream.emits(frames).through(rewriteId[IO](id.value, target, bufferLimit))

  // Construction and composition

  val empty: ResponseStream = Stream.empty

  def defer(next: => ResponseStream): ResponseStream = Stream.suspend(next)

  def decode(
      bytes: Stream[IO, Byte],
      version: Version,
      upstream: Option[String],
      bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default
  ): ResponseStream =
    bytes.through(streams.decodeResponse(version, upstream, bufferLimit))

  def errors(ids: List[RequestID], error: JrpcError, source: ErrorSource): ResponseStream =
    Stream.emits(ids.map(ResponseFrame.errorResponse(_, error, source)))

  def errors(ids: List[RequestID], error: JrpcError): ResponseStream =
    errors(ids, error, ErrorSource.Lobster(error.message))

  sealed trait Stored:
    def upstream: Option[String]
    def bodySize: Int
    def valid: Boolean = bodySize > 2
    // Replace only the opening brace. No stored position participates in the splice.
    final def replay(id: RequestID): ResponseStream =
      val token = ResponseFrame.idTokenBytes(id)
      if !valid || bodySize.toLong + token.length + 1 > Int.MaxValue then Stream.raiseError[IO](invalid)
      else
        val bytes = Chunk.singleton('{'.toByte) ++ Chunk.array(token) ++ Chunk.singleton(','.toByte)
        val ctx   = IDContext(id, 1, 1 + token.length)
        replayWith(ResponseFrame.Header(bytes, ctx, upstream), ctx)

    protected def replayWith(header: ResponseFrame.Header, ctx: IDContext.Found): ResponseStream

  /**
   * A complete JSON object without the top-level request ID.
   */
  final case class Materialized(bytes: Chunk[Byte], upstream: Option[String] = None) extends Stored:
    def bodySize: Int           = bytes.size
    override def valid: Boolean = super.valid && bytes(0) == '{' && bytes(bodySize - 1) == '}'

    protected def replayWith(header: ResponseFrame.Header, ctx: IDContext.Found): ResponseStream =
      Stream.emit(header) ++ Stream.emit(ResponseFrame.BodyEnd(bytes.drop(1), ctx))

  /**
   * Each subscriber pulls its own pages and prepends its own ID once.
   */
  final case class Paged(
      bodySize: Int,
      upstream: Option[String],
      pages: Stream[IO, Chunk[Byte]]
  ) extends Stored:
    protected def replayWith(header: ResponseFrame.Header, ctx: IDContext.Found): ResponseStream =
      def loop(rest: Stream[IO, Chunk[Byte]], remaining: Int): Pull[IO, ResponseFrame, Unit] =
        rest.pull.uncons1.flatMap {
          case None                                                     => Pull.raiseError[IO](truncated)
          case Some((page, _)) if page.isEmpty || page.size > remaining => Pull.raiseError[IO](invalid)
          case Some((page, tail))                                       =>
            val first = remaining == bodySize
            val last  = page.size == remaining
            if (first && page(0) != '{') || (last && page(page.size - 1) != '}') then Pull.raiseError[IO](invalid)
            else
              val body  = if first then page.drop(1) else page
              val start = if first then Pull.output1(header) else Pull.done
              if last then start >> Pull.output1(ResponseFrame.BodyEnd(body, ctx))
              else start >> Pull.output1(ResponseFrame.Body(body, ctx)) >> loop(tail, remaining - page.size)
        }
      loop(pages, bodySize).stream

  def concat(all: List[ResponseStream]): ResponseStream = Stream.emits(all).flatMap(checked)

  def merge(all: List[ResponseStream]): ResponseStream = all match
    case Nil        => empty
    case one :: Nil => one
    case many       =>
      Semaphore[IO](1).respond { sem =>
        Stream.emits(many).map(_.through(synchronize(sem))).parJoinUnbounded
      }

  extension [A](effect: IO[A]) def respond(f: A => ResponseStream): ResponseStream = Stream.eval(effect).flatMap(f)

  extension [A](resource: Resource[IO, A])
    def respond(f: A => ResponseStream): ResponseStream = Stream.resource(resource).flatMap(f)

  extension (effect: IO[Unit]) def thenRespond(next: => ResponseStream): ResponseStream = Stream.exec(effect) ++ next

  extension (condition: IO[Boolean])
    def ifResponse(yes: => ResponseStream, no: => ResponseStream): ResponseStream =
      condition.respond(ok => if ok then yes else no)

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

    // Per-object operations

    /**
     * Observe the selected endpoint before forwarding the first chunk, even for a streamed response.
     */
    def observeFirstUpstream(record: String => IO[Unit]): ResponseStream =
      self.pull.uncons.flatMap {
        case Some((chunk, tail)) =>
          val observe = chunk.head.flatMap(_.upstreamName).fold(Pull.done)(name => Pull.eval(record(name)))
          observe >> Pull.output(chunk) >> tail.pull.echo
        case None => Pull.done
      }.stream

    def completions: Stream[IO, Completion] = events(completionBatches(checked(self)))

    def observeCompleted(f: Completion => IO[Unit]): ResponseStream = tapEvents(completionBatches(self))(f)

    def collectSuccessful(limit: Long): Stream[IO, Collected] = events(successfulBatches(self, limit))

    def tapSuccessful(limit: Long)(f: Collected => IO[Unit]): ResponseStream =
      tapEvents(successfulBatches(self, limit))(f)

    // Read the original once. A second cursor waiting for the merge permit would pin the replay chain.
    def replayForDuplicates(
        original: RequestID,
        duplicates: List[RequestID],
        limit: ResponseBufferLimit
    )(onOverflow: => ResponseStream): ResponseStream =
      if duplicates.isEmpty then self
      else
        def replay(result: Replay): ResponseStream = result match
          case Replay.Overflow            => onOverflow
          case Replay.Buffered(_, frames) =>
            Stream.emits(duplicates).flatMap(id => Stream.emits(frames).through(rewriteId[IO](original, id, limit)))

        replayBatches(self, limit).flatMap { batch =>
          Stream.chunk(batch.chunk) ++ Stream.emits(batch.events).flatMap(event => replay(event.value))
        }

    /**
     * Hold only candidate errors. Once any bytes are forwarded, the whole object passes through.
     */
    def replaceAdjacentErrors[A](eligible: ErrorContext => Boolean, maxBytes: Long)(
        select: (IDContext.Final, ErrorContext) => Option[A]
    )(replace: NonEmptyList[A] => ResponseStream): ResponseStream =
      val decisions = errorDecisions(checked(self), eligible, maxBytes)(select)
      streams.groupAdjacentRight(decisions).flatMap {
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
          trackRequest(self, isFailure)(firstByte => outcome.set(Succeeded(firstByte - began)))
        }
      }

  // Request timing and completion

  private def trackRequest(input: Value, isFailure: ErrorContext => Boolean)(
      succeed: FiniteDuration => IO[Unit]
  ): Value =
    def failed(frame: ResponseFrame): Boolean = frame match
      case ResponseFrame.ErrorBodyEnd(_, _, err) => isFailure(err)
      case _                                     => false

    def loop(s: Value, phase: Phase, firstByte: Option[FiniteDuration]): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons.flatMap:
        case None if phase == Phase.Idle => firstByte.fold(Pull.done)(t => Pull.eval(succeed(t)))
        case None                        => Pull.done
        case Some((chunk, tail))         =>
          val hasFailure = chunk.exists(failed)
          val next       = phase.advance(chunk)
          if hasFailure || next == Phase.Invalid then Pull.output(chunk) >> tail.pull.echo
          else if firstByte.isDefined || chunk.isEmpty then Pull.output(chunk) >> loop(tail, next, firstByte)
          else Pull.eval(IO.monotonic).flatMap(t => Pull.output(chunk) >> loop(tail, next, Some(t)))
    loop(input, Phase.Idle, None).stream

  private def completionBatches(input: Value): Stream[IO, Batch[Completion]] =
    perObject[Long, Completion](input, 0L) { (size, frame) =>
      val total = size + frame.byteSize
      val event = frame match
        case end: ResponseFrame.BodyEnd      => Some(Completion.Success(end.id, total))
        case end: ResponseFrame.ErrorBodyEnd => Some(Completion.Failure(end.id, end.error))
        case _                               => None
      (total, event)
    }

  // Bounded buffering: successful responses, duplicate replay and failover

  private final case class Buffer(size: Long, id: Option[RequestID], frames: Vector[ResponseFrame]):
    def appendResult(frame: ResponseFrame, limit: Long): Option[Buffer] =
      val total = size + frame.byteSize
      if frame.isError || total > limit || total > Int.MaxValue then None
      else
        val found = frame match
          case ResponseFrame.Header(_, c: IDContext.Found, _) => Some(c.value)
          case ResponseFrame.Body(_, c: IDContext.Found)      => Some(c.value)
          case ResponseFrame.BodyEnd(_, c: IDContext.Found)   => Some(c.value)
          case _                                              => None
        if id.isDefined && found.isDefined && id != found then None
        else Some(Buffer(total, found.orElse(id), frames :+ frame))

  private object Buffer:
    val empty = Buffer(0L, None, Vector.empty)

  private def successfulBatches(input: Value, limit: Long): Stream[IO, Batch[Collected]] =
    // None releases the buffer and suppresses the rest of this object.
    perObject[Option[Buffer], Collected](input, Some(Buffer.empty)) { (held, frame) =>
      val next = held.flatMap(_.appendResult(frame, limit))
      val hit  = frame match
        case ResponseFrame.BodyEnd(_, ctx: IDContext.Found) =>
          next.filter(b => ctx.isValidFor(b.size.toInt)).map(b => new Collected(b.frames, ctx))
        case _ => None
      (next, hit)
    }

  private enum Replay:
    case Buffered(bytes: Long, frames: Vector[ResponseFrame])
    case Overflow

  private def replayBatches(input: Value, limit: ResponseBufferLimit): Stream[IO, Batch[Replay]] =
    val single = input.through(validate[IO](Shape.Single))
    perObject[Replay, Replay](single, Replay.Buffered(0L, Vector.empty)) { (state, frame) =>
      val next = state match
        case Replay.Buffered(bytes, frames) if bytes + frame.byteSize <= limit.bytes =>
          Replay.Buffered(bytes + frame.byteSize, frames :+ frame)
        case _ => Replay.Overflow
      // Even on overflow the original response must finish before we answer the duplicates.
      frame match
        case _: ResponseFrame.BodyEnd | _: ResponseFrame.ErrorBodyEnd => (next, Some(next))
        case _                                                        => (next, None)
    }

  // Left forwards the original frames. Right groups selected calls for one retry.
  private type ErrorDecision[A] = Either[Chunk[ResponseFrame], A]

  private def errorDecisions[A](input: Value, eligible: ErrorContext => Boolean, maxBytes: Long)(
      select: (IDContext.Final, ErrorContext) => Option[A]
  ): Stream[IO, ErrorDecision[A]] =
    val batches = perObject[Option[Buffer], ErrorDecision[A]](input, Some(Buffer.empty)) { (held, frame) =>
      def forward = (None, Some(Left(Chunk.singleton(frame))))
      held match
        case None                      => forward
        case Some(_) if !frame.isError => forward
        case Some(prefix)              =>
          val size     = prefix.size + frame.byteSize
          def original = Chunk.from(prefix.frames :+ frame)
          frame match
            case ResponseFrame.ErrorHeader(_, err, _) if !eligible(err) => forward
            case _ if size > maxBytes                                   => (None, Some(Left(original)))
            case ResponseFrame.ErrorBodyEnd(_, id, err)                 =>
              val selected = if eligible(err) then select(id, err) else None
              (None, Some(selected.toRight(original)))
            case _ => (Some(prefix.copy(size = size, frames = prefix.frames :+ frame)), None)
    }
    events(batches)

  // Preserve the input chunk and the position of each event inside it.
  private final case class Event[A](end: Int, value: A)
  private final case class Batch[A](chunk: Chunk[ResponseFrame], events: List[Event[A]])
  private final case class Cursor[A](phase: Phase, state: A)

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

  // Observers can discard a broken prefix on a new header. Writers cannot retract bytes already sent.
  private def perObject[State, Output](input: Value, initial: State)(
      consume: (State, ResponseFrame) => (State, Option[Output])
  ): Stream[IO, Batch[Output]] =
    val idle = Cursor(Phase.Idle, initial)
    input.chunks
      .mapAccumulate(idle) { (cursor, chunk) =>
        val events = List.newBuilder[Event[Output]]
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

  // Frame validation and synchronization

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

  // A terminal frame can be a whole response. Never let it close another producer's prefix.
  private def checked(s: Value): Value = s.through(validate[IO](Shape.Multiple))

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

  // Keep the permit until the last frame, even if an object spans several chunks.
  private[response] def synchronize(sem: Semaphore[IO]): Pipe[IO, ResponseFrame, ResponseFrame] = stream =>
    Stream.eval(IO.ref(false)).flatMap { held =>
      val acquire = IO.uncancelable(poll => poll(sem.acquire) *> held.set(true))
      val release = IO.uncancelable(_ => held.getAndSet(false).flatMap(wasHeld => IO.whenA(wasHeld)(sem.release)))

      def emitFrames(chunk: Chunk[ResponseFrame], idx: Int, phase: Phase): Pull[IO, ResponseFrame, Phase] =
        if idx == chunk.size then Pull.pure(phase)
        else
          val frame = chunk(idx)
          phase.step(frame) match
            case Phase.Invalid => Pull.raiseError[IO](invalid)
            case next          =>
              val before = if phase == Phase.Idle then Pull.eval(acquire) else Pull.done
              val after  = if next == Phase.Idle then Pull.eval(release) else Pull.done
              before >> Pull.output1(frame) >> after >> emitFrames(chunk, idx + 1, next)

      def go(s: Value, phase: Phase): Pull[IO, ResponseFrame, Unit] =
        s.pull.uncons.flatMap:
          case None if phase != Phase.Idle => Pull.raiseError[IO](truncated)
          case None                        => Pull.done
          case Some((chunk, rest)) if phase == Phase.Idle && phase.advance(chunk) == Phase.Idle =>
            Pull.eval(acquire) >> Pull.output(chunk) >> Pull.eval(release) >> go(rest, Phase.Idle)
          case Some((chunk, rest)) => emitFrames(chunk, 0, phase).flatMap(next => go(rest, next))
      go(stream, Phase.Idle).stream.onFinalize(release)
    }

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
