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
import lobster.RequestID
import lobster.ResponseFrame
import lobster.Shape
import lobster.Version

/**
 * Only the protocol package may construct or inspect a stream of individual frames.
 */
type ResponseStream = ResponseStream.Value

object ResponseStream:
  opaque type Value = Stream[IO, ResponseFrame]
  private[response] def wrap(s: Stream[IO, ResponseFrame]): Value = s
  private[response] def raw(s: Value): Stream[IO, ResponseFrame]  = s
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
      wrap(Stream.emits(frames).through(rewriteId[IO](id.value, target)))

  val empty: ResponseStream = wrap(Stream.empty)
  def decode(bytes: Stream[IO, Byte], version: Version, metadata: Option[Chunk[Byte]]): ResponseStream =
    val decoded = bytes.through(streams.decode)
    val patched = if version == Version.V1 then decoded.map(ProtocolV1.patch) else decoded
    wrap(
      metadata.fold(patched)(meta =>
        patched.map {
          case end: ResponseFrame.BodyEnd => end.copy(metadata = Some(meta))
          case f                          => f
        }
      )
    )
  def errors(errors: List[ResponseFrame.ErrorBodyEnd]): ResponseStream = wrap(Stream.emits(errors))
  def stored(id: RequestID, bytes: Array[Byte], bounds: (Int, Int), metadata: Option[Chunk[Byte]]): ResponseStream =
    wrap(Stream.chunk(ResponseFrame.withId(bytes, bounds, id, metadata)))
  def eval[A](io: IO[A])(f: A => ResponseStream): ResponseStream = wrap(Stream.eval(io).flatMap(a => raw(f(a))))
  def resource[A](r: Resource[IO, A])(f: A => ResponseStream): ResponseStream = wrap(
    Stream.resource(r).flatMap(a => raw(f(a)))
  )
  def exec(io: IO[Unit]): ResponseStream                = wrap(Stream.exec(io))
  def concat(all: List[ResponseStream]): ResponseStream = wrap(Stream.emits(all).flatMap(raw))
  def merge(all: List[ResponseStream]): ResponseStream  = all match
    case Nil        => empty
    case one :: Nil => one
    case many       =>
      wrap(Stream.eval(Semaphore[IO](1)).flatMap { sem =>
        Stream.emits(many).map(s => raw(s).through(synchronize(sem))).parJoinUnbounded
      })

  extension (self: Value)
    def lastSuccessful: IO[Boolean] = raw(self)
      .through(Framing.checked)
      .collect {
        case _: ResponseFrame.BodyEnd      => true
        case _: ResponseFrame.ErrorBodyEnd => false
      }
      .compile
      .last
      .map(_.getOrElse(false))
    def ifEmpty(fallback: => ResponseStream): ResponseStream = wrap(raw(self).pull.uncons.flatMap {
      case Some((chunk, tail)) => Pull.output(chunk) >> tail.pull.echo
      case None                => raw(fallback).pull.echo
    }.stream)
    def withErrorSource(source: ErrorSource): ResponseStream = wrap(raw(self).map {
      case f: ResponseFrame.ErrorHeader  => f.copy(error = f.error.copy(source = source))
      case f: ResponseFrame.ErrorBody    => f.copy(error = f.error.copy(source = source))
      case f: ResponseFrame.ErrorBodyEnd => f.copy(error = f.error.copy(source = source))
      case other                         => other
    })
    def ++(next: => ResponseStream): ResponseStream   = wrap(raw(self) ++ raw(next))
    def drain: IO[Unit]                               = raw(self).compile.drain
    def encode(shape: Shape): Stream[IO, Chunk[Byte]] =
      raw(self).through(Framing.checked).through(streams.encode(shape))
    def recoverBetweenObjects(f: (Throwable, Set[RequestID]) => ResponseStream): ResponseStream =
      wrap(raw(self).through(streams.recoverBetweenObjects((e, ids) => raw(f(e, ids)))))
    def onFinalize(release: IO[Unit]): ResponseStream               = wrap(raw(self).onFinalize(release))
    def observeCompleted(f: Completion => IO[Unit]): ResponseStream =
      wrap(Observe.completions(raw(self)).evalTap(_.events.traverse_(f)).flatMap(b => Stream.chunk(b.chunk)))
    def collectSuccessful(limit: Long): IO[Map[RequestID, Collected]] =
      Observe
        .successful(raw(self), limit)
        .flatMap(b => Stream.emits(b.events))
        .map(c => c.id.value -> c)
        .compile
        .to(Map)
    def tapSuccessful(limit: Long)(f: Collected => IO[Unit]): ResponseStream =
      wrap(Observe.successful(raw(self), limit).evalTap(_.events.traverse_(f)).flatMap(b => Stream.chunk(b.chunk)))
    def observeRequest(
        isFailure: ErrorContext => Boolean
    )(done: (Option[Long], Boolean) => IO[Unit], failed: IO[Unit] = IO.unit): ResponseStream =
      wrap(Observe.request(raw(self), isFailure, done, failed))

    def recoverErrors(req: lobster.RPCRequest, eligible: ErrorContext => Boolean)(
        retry: lobster.RequestBody => ResponseStream
    ): ResponseStream = wrap(Retry(raw(self), req, eligible, body => raw(retry(body))))
