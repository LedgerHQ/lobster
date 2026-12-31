// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.RaiseThrowable
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import java.io.IOException
import lobster.circe.given

enum IDContext:
  case Absent
  case Pending
  case Found(value: RequestID, from: Int, to: Int)

object IDContext:
  type Final = IDContext.Absent.type | IDContext.Found

  def apply(value: RequestID, from: Int, to: Int): IDContext.Found = Found(value, from, to)

  def validBounds(from: Int, to: Int, size: Int): Boolean =
    from >= 0 && from <= to && to <= size

  extension (f: IDContext.Found) def isValidFor(size: Int): Boolean = validBounds(f.from, f.to, size)

// Where an error response comes from. The logs depend on it.
enum ErrorSource:
  case Node                                       // the node answered with an error
  case EmptyResult                                // the node answered with result: null (and no error object)
  case UpstreamHttp(status: Int, message: String) // the upstream returned a non-2xx HTTP status (e.g. 429, 502, 503)
  case Transport(message: String)                 // connection refused, timeout, TCP reset, ...
  case Lobster(message: String)                   // Lobster internal failure
  case Policy                                     // Lobster refused the method on purpose: Deny, MethodFilter

final case class ErrorContext(
    source: ErrorSource,
    code: Option[Int] = None,
    message: Option[String] = None
)

object ErrorContext:
  /**
   * Default upstream failure classifier: all HTTP 4xx/5xx responses and transport errors.
   */
  val isUpstreamFailure: ErrorContext => Boolean = failurePredicate()

  /**
   * Builds a failure classifier treating all HTTP 4xx/5xx responses (excluding
   * `nonErrorHttpStatusCodes`), transport errors, and JSON-RPC errors matching `jrpcErrorCodes` as
   * failures.
   */
  def failurePredicate(
      nonErrorHttpStatusCodes: Set[Int] = Set.empty,
      jrpcErrorCodes: Set[Int] = Set.empty
  ): ErrorContext => Boolean =
    err =>
      err.source match
        case ErrorSource.UpstreamHttp(status, _) =>
          (status >= 400 && !nonErrorHttpStatusCodes.contains(status)) ||
          err.code.exists(jrpcErrorCodes.contains)
        case _: ErrorSource.Transport =>
          true
        case ErrorSource.Node =>
          err.code.exists(jrpcErrorCodes.contains)
        case _ =>
          false

enum ResponseFrame:
  case Header(chunk: Chunk[Byte], id: IDContext, upstream: Option[String] = None)
  case Body(chunk: Chunk[Byte], id: IDContext)
  case BodyEnd(chunk: Chunk[Byte], id: IDContext.Final)
  case ErrorHeader(chunk: Chunk[Byte], error: ErrorContext, upstream: Option[String] = None)
  case ErrorBody(chunk: Chunk[Byte], error: ErrorContext)
  case ErrorBodyEnd(chunk: Chunk[Byte], id: IDContext.Final, error: ErrorContext)

  def isError: Boolean = this match
    case _: ErrorHeader | _: ErrorBody | _: ErrorBodyEnd => true
    case _                                               => false

  def bytes: Chunk[Byte] = this match
    case Header(chunk, _, _)       => chunk
    case Body(chunk, _)            => chunk
    case BodyEnd(chunk, _)         => chunk
    case ErrorHeader(chunk, _, _)  => chunk
    case ErrorBody(chunk, _)       => chunk
    case ErrorBodyEnd(chunk, _, _) => chunk

  def byteSize: Int = bytes.size

  private[lobster] def upstreamName: Option[String] = this match
    case Header(_, _, name)      => name
    case ErrorHeader(_, _, name) => name
    case _                       => None

  /**
   * Returns `Some(ctx)` iff this frame is a [[ResponseFrame.Header]] carrying an [[IDContext.Found]]
   * matching `expectedId` whose byte span lies entirely within this frame.
   */
  def validHeaderId(expectedId: RequestID): Option[IDContext.Found] = this match
    case Header(h, ctx: IDContext.Found, _) if ctx.value == expectedId && ctx.isValidFor(h.size) => Some(ctx)
    case _                                                                                       => None

object ResponseFrame:

  private def validateId(
      id: IDContext.Final,
      totalBytes: Long,
      expectedId: RequestID
  ): Option[IDContext.Found] =
    if totalBytes < 0 || totalBytes > Int.MaxValue then None
    else
      id match
        case ctx: IDContext.Found if ctx.value == expectedId && ctx.isValidFor(totalBytes.toInt) => Some(ctx)
        case _                                                                                   => None

  extension (end: ResponseFrame.BodyEnd)
    def validId(totalBytes: Long, expectedId: RequestID): Option[IDContext.Found] =
      validateId(end.id, totalBytes, expectedId)

  extension (end: ResponseFrame.ErrorBodyEnd)
    def validId(totalBytes: Long, expectedId: RequestID): Option[IDContext.Found] =
      validateId(end.id, totalBytes, expectedId)

  def lobsterErrorResponse(id: RequestID, error: JrpcError): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.Lobster(error.message))

  def transportErrorResponse(id: RequestID, error: JrpcError, message: String): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.Transport(message))

  def policyErrorResponse(id: RequestID, error: JrpcError): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.Policy)

  private[lobster] def idTokenBytes(id: RequestID): Array[Byte] = id match
    case RequestID.Num(v) => s""""id":$v""".getBytes("UTF-8")
    case RequestID.Txt(v) => s""""id":${Json.fromString(v).noSpaces}""".getBytes("UTF-8")

  private[lobster] def matchesId(chunk: Chunk[Byte], from: Int, to: Int, token: Array[Byte]): Boolean =
    chunk match
      case Chunk.ArraySlice(bytes, offset, size) =>
        to - from == token.length && IDContext.validBounds(from, to, size) &&
        java.util.Arrays.equals(bytes, offset + from, offset + to, token, 0, token.length)
      case _ => false

  def spliceId(chunk: Chunk[Byte], from: Int, to: Int, id: RequestID): (Chunk[Byte], IDContext.Found) =
    val token   = idTokenBytes(id)
    val patched =
      if matchesId(chunk, from, to, token) then chunk else chunk.take(from) ++ Chunk.array(token) ++ chunk.drop(to)
    (patched, IDContext.Found(id, from, from + token.length))

  def errorResponse(id: RequestID, error: JrpcError, source: ErrorSource): ResponseFrame.ErrorBodyEnd =
    val idJson = id match
      case RequestID.Num(v) => Json.fromInt(v)
      case RequestID.Txt(v) => Json.fromString(v)
    val json                   = Json.obj("jsonrpc" -> Json.fromString("2.0"), "id" -> idJson, "error" -> error.asJson)
    val raw                    = json.noSpaces.getBytes("UTF-8")
    val idToken                = idTokenBytes(id)
    val idFrom                 = """{"jsonrpc":"2.0",""".length
    val idTo                   = idFrom + idToken.length
    val idCtx: IDContext.Final =
      if idTo <= raw.length && java.util.Arrays.equals(raw, idFrom, idTo, idToken, 0, idToken.length) then
        IDContext(id, idFrom, idTo)
      else IDContext.Absent
    ResponseFrame.ErrorBodyEnd(
      Chunk.array(raw),
      idCtx,
      ErrorContext(source, Some(error.code), Some(error.message))
    )

package response {
  import lobster.ResponseFrame.spliceId

  /**
   * Rewrites a single JSON-RPC object's `"id"` from `expectedId` to `targetId` driven uniformly by
   * [[IDContext]]:
   *   - `targetId == expectedId`: validate framing and forward the original chunks.
   *   - [[IDContext.Absent]]: streams frames zero-copy in O(1) memory.
   *   - [[IDContext.Pending]] (and error frames): buffers until [[IDContext.Found]] (or
   *     `BodyEnd`/`ErrorBodyEnd`), flushing back to O(1) streaming if a subsequent frame reports
   *     [[IDContext.Absent]].
   *   - [[IDContext.Found]]: splices via [[spliceId]] and streams any remaining tail zero-copy.
   *   - The byte limit covers pending ID prefixes and errors, whose ID is available only at the end.
   */
  private[response] def rewriteId[F[_]: RaiseThrowable](
      expectedId: RequestID,
      targetId: RequestID,
      bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default
  ): Pipe[F, ResponseFrame, ResponseFrame] =
    val checked = ResponseStream.validate[F](Shape.Single)
    if targetId == expectedId then checked
    else
      def oversized: Pull[F, ResponseFrame, Unit] =
        Pull.raiseError[F](
          new IOException(s"rewriting response ID exceeded maxResponseBufferBytes=${bufferLimit.bytes}")
        )

      def streamTail(s: Stream[F, ResponseFrame], ctx: IDContext.Found): Pull[F, ResponseFrame, Unit] =
        s.pull.uncons1.flatMap:
          case Some((ResponseFrame.Body(b, _), rest)) =>
            Pull.output1(ResponseFrame.Body(b, ctx)) >> streamTail(rest, ctx)
          case Some((ResponseFrame.BodyEnd(e, _), rest)) =>
            Pull.output1(ResponseFrame.BodyEnd(e, ctx)) >> streamTail(rest, ctx)
          case Some((ResponseFrame.ErrorBodyEnd(e, _, err), rest)) =>
            Pull.output1(ResponseFrame.ErrorBodyEnd(e, ctx, err)) >> streamTail(rest, ctx)
          case Some((f, rest)) =>
            Pull.output1(f) >> streamTail(rest, ctx)
          case None => Pull.done

      def spliceBuffered(
          frames: Vector[ResponseFrame],
          baseOffset: Long,
          bufferedBytes: Long,
          id: IDContext.Final
      ): Option[(Chunk[Byte], IDContext.Found)] =
        if baseOffset < 0 || bufferedBytes < 0 || bufferedBytes > Int.MaxValue then None
        else
          id match
            case ctx: IDContext.Found if ctx.value == expectedId =>
              val localFromL = ctx.from.toLong - baseOffset
              val localToL   = ctx.to.toLong - baseOffset
              if localFromL >= 0L && localFromL <= localToL && localToL <= bufferedBytes then
                val (patched, localNewCtx) =
                  spliceId(ResponseStream.frameBytes(frames), localFromL.toInt, localToL.toInt, targetId)
                val globalNewCtx: IDContext.Found =
                  IDContext(targetId, ctx.from, ctx.from + (localNewCtx.to - localNewCtx.from))
                Some((patched, globalNewCtx))
              else None
            case _ => None

      def finishFound(
          all: Vector[ResponseFrame],
          ctx: IDContext.Found,
          baseOffset: Long,
          bufferedBytes: Long,
          headerEmitted: Boolean,
          rest: Stream[F, ResponseFrame]
      ): Pull[F, ResponseFrame, Unit] =
        spliceBuffered(all, baseOffset, bufferedBytes, ctx) match
          case Some((patched, newCtx)) =>
            val out =
              if headerEmitted then Pull.output1(ResponseFrame.Body(patched, newCtx))
              else Pull.output1(ResponseFrame.Header(patched, newCtx, all.headOption.flatMap(_.upstreamName)))
            out >> streamTail(rest, newCtx)
          case None =>
            Pull.raiseError[F](new IOException("cached upstream response has invalid id bounds"))

      def finishBodyEnd(
          all: Vector[ResponseFrame],
          end: ResponseFrame.BodyEnd,
          baseOffset: Long,
          bufferedBytes: Long,
          headerEmitted: Boolean,
          rest: Stream[F, ResponseFrame]
      ): Pull[F, ResponseFrame, Unit] =
        spliceBuffered(all, baseOffset, bufferedBytes, end.id) match
          case Some((patched, newCtx)) =>
            val out =
              if headerEmitted then Pull.output1(ResponseFrame.BodyEnd(patched, newCtx))
              else
                Pull.output(
                  Chunk(
                    ResponseFrame.Header(Chunk.empty, IDContext.Absent, all.headOption.flatMap(_.upstreamName)),
                    ResponseFrame.BodyEnd(patched, newCtx)
                  )
                )
            out >> rest.drain.pull.echo
          case None =>
            Pull.raiseError[F](new IOException("cached upstream response has invalid id bounds"))

      def finishErrorBodyEnd(
          all: Vector[ResponseFrame],
          errEnd: ResponseFrame.ErrorBodyEnd,
          baseOffset: Long,
          bufferedBytes: Long,
          rest: Stream[F, ResponseFrame]
      ): Pull[F, ResponseFrame, Unit] =
        spliceBuffered(all, baseOffset, bufferedBytes, errEnd.id) match
          case Some((patched, newCtx)) =>
            val header = all.headOption match
              case Some(h: ResponseFrame.ErrorHeader) => Pull.output1(h.copy(chunk = Chunk.empty))
              case _                                  => Pull.done
            header >> Pull.output1(ResponseFrame.ErrorBodyEnd(patched, newCtx, errEnd.error)) >>
              rest.drain.pull.echo
          case None if errEnd.id == IDContext.Absent =>
            Stream.emits(all).pull.echo >> rest.drain.pull.echo
          case None =>
            Pull.raiseError[F](new IOException("cached upstream error response has invalid id bounds"))

      def streaming(
          s: Stream[F, ResponseFrame],
          streamedBytes: Long,
          headerEmitted: Boolean
      ): Pull[F, ResponseFrame, Unit] =
        s.pull.uncons1.flatMap:
          case Some(
                (f @ (ResponseFrame.Header(_, IDContext.Absent, _) | ResponseFrame.Body(_, IDContext.Absent)), rest)
              ) =>
            val nextHeaderEmitted = headerEmitted || f.isInstanceOf[ResponseFrame.Header]
            Pull.output1(f) >> streaming(rest, streamedBytes + f.byteSize.toLong, nextHeaderEmitted)

          case Some((h @ ResponseFrame.Header(_, ctx: IDContext.Found, _), rest)) =>
            finishFound(Vector(h), ctx, streamedBytes, h.byteSize.toLong, headerEmitted, rest)

          case Some((b @ ResponseFrame.Body(_, ctx: IDContext.Found), rest)) =>
            finishFound(Vector(b), ctx, streamedBytes, b.byteSize.toLong, headerEmitted, rest)

          // A cache hit with the leader's original ID consists of an empty header and the stored slice.
          case Some((ResponseFrame.BodyEnd(bytes, ctx: IDContext.Found), rest))
              if headerEmitted && streamedBytes == 0 && ctx.value == expectedId && ctx.isValidFor(bytes.size) =>
            val body = ResponseStream.replayBody(bytes, ctx.from, ctx.to, targetId)
            ResponseStream.emitSeparately(body).pull.echo >> rest.drain.pull.echo

          case Some((end: ResponseFrame.BodyEnd, rest)) =>
            finishBodyEnd(Vector(end), end, streamedBytes, end.byteSize.toLong, headerEmitted, rest)

          case Some((f, _)) if f.byteSize > bufferLimit.bytes => oversized

          case Some((errEnd: ResponseFrame.ErrorBodyEnd, rest)) =>
            finishErrorBodyEnd(Vector(errEnd), errEnd, streamedBytes, errEnd.byteSize.toLong, rest)

          case Some((f, rest)) =>
            buffering(rest, Vector(f), streamedBytes, f.byteSize.toLong, headerEmitted)

          case None => Pull.done

      def buffering(
          s: Stream[F, ResponseFrame],
          acc: Vector[ResponseFrame],
          baseOffset: Long,
          bufferedBytes: Long,
          headerEmitted: Boolean
      ): Pull[F, ResponseFrame, Unit] =
        s.pull.uncons1.flatMap:
          case Some((b @ ResponseFrame.Body(chunk, IDContext.Absent), rest)) =>
            val nextHeaderEmitted = headerEmitted || acc.headOption.exists(_.isInstanceOf[ResponseFrame.Header])
            Stream.emits(acc :+ b).pull.echo >>
              streaming(rest, baseOffset + bufferedBytes + chunk.size.toLong, nextHeaderEmitted)

          case Some((f, _)) if bufferedBytes + f.byteSize > bufferLimit.bytes => oversized

          case Some((b @ ResponseFrame.Body(chunk, ctx: IDContext.Found), rest)) =>
            finishFound(acc :+ b, ctx, baseOffset, bufferedBytes + chunk.size.toLong, headerEmitted, rest)

          case Some((end: ResponseFrame.BodyEnd, rest)) =>
            finishBodyEnd(acc :+ end, end, baseOffset, bufferedBytes + end.byteSize.toLong, headerEmitted, rest)

          case Some((errEnd: ResponseFrame.ErrorBodyEnd, rest)) =>
            finishErrorBodyEnd(acc :+ errEnd, errEnd, baseOffset, bufferedBytes + errEnd.byteSize.toLong, rest)

          case Some((f, rest)) =>
            buffering(rest, acc :+ f, baseOffset, bufferedBytes + f.byteSize.toLong, headerEmitted)

          case None => Pull.done

      in => streaming(checked(in), 0L, headerEmitted = false).stream
}
