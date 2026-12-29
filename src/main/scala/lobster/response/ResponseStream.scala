// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import cats.effect.IO
import cats.effect.Resource
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pull
import fs2.Stream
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
  private def checked(s: Value): Stream[IO, ResponseFrame] = s.through(Framing.checked)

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

  private def tapEvents[A](batches: Stream[IO, Framing.Batch[A]])(f: A => IO[Unit]): ResponseStream =
    batches.evalTap(_.events.traverse_(f)).flatMap(b => Stream.chunk(b.chunk))
