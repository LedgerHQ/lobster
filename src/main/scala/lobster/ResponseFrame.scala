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

final case class IDContext(value: RequestID, from: Int, to: Int):
  def isValidFor(size: Int): Boolean = IDContext.validBounds(from, to, size)

object IDContext:
  def validBounds(from: Int, to: Int, size: Int): Boolean =
    from >= 0 && from <= to && to <= size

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
  case Header(chunk: Chunk[Byte], id: Option[IDContext] = None, mayContainId: Boolean = true)
  case Body(chunk: Chunk[Byte], id: Option[IDContext] = None, mayContainId: Boolean = true)
  case BodyEnd(chunk: Chunk[Byte], id: Option[IDContext], metadata: Option[Chunk[Byte]] = None)
  case ErrorHeader(chunk: Chunk[Byte], error: ErrorContext)
  case ErrorBody(chunk: Chunk[Byte], error: ErrorContext)
  case ErrorBodyEnd(chunk: Chunk[Byte], id: Option[IDContext], error: ErrorContext)

  def isError: Boolean = this match
    case _: ErrorHeader | _: ErrorBody | _: ErrorBodyEnd => true
    case _                                               => false

  def bytes: Chunk[Byte] = this match
    case Header(chunk, _, _)       => chunk
    case Body(chunk, _, _)         => chunk
    case BodyEnd(chunk, _, _)      => chunk
    case ErrorHeader(chunk, _)     => chunk
    case ErrorBody(chunk, _)       => chunk
    case ErrorBodyEnd(chunk, _, _) => chunk

  def byteSize: Int = bytes.size

  /**
   * Returns `Some(ctx)` iff this frame is a [[ResponseFrame.Header]] carrying an [[IDContext]]
   * matching `expectedId` whose byte span lies entirely within this frame.
   */
  def validHeaderId(expectedId: RequestID): Option[IDContext] = this match
    case Header(h, Some(ctx), _) if ctx.value == expectedId && ctx.isValidFor(h.size) => Some(ctx)
    case _                                                                            => None

object ResponseFrame:

  private def validateId(id: Option[IDContext], totalBytes: Long, expectedId: RequestID): Option[IDContext] =
    if totalBytes < 0 || totalBytes > Int.MaxValue then None
    else id.filter(ctx => ctx.value == expectedId && ctx.isValidFor(totalBytes.toInt))

  extension (end: ResponseFrame.BodyEnd)
    def validId(totalBytes: Long, expectedId: RequestID): Option[IDContext] =
      validateId(end.id, totalBytes, expectedId)

  extension (end: ResponseFrame.ErrorBodyEnd)
    def validId(totalBytes: Long, expectedId: RequestID): Option[IDContext] =
      validateId(end.id, totalBytes, expectedId)

  def lobsterErrorResponse(id: RequestID, error: JrpcError): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.Lobster(error.message))

  def transportErrorResponse(id: RequestID, error: JrpcError, message: String): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.Transport(message))

  def policyErrorResponse(id: RequestID, error: JrpcError): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.Policy)

  private def idTokenBytes(id: RequestID): Array[Byte] = id match
    case RequestID.Num(v) => s""""id":$v""".getBytes("UTF-8")
    case RequestID.Txt(v) => s""""id":${Json.fromString(v).noSpaces}""".getBytes("UTF-8")

  def spliceId(chunk: Chunk[Byte], from: Int, to: Int, id: RequestID): (Chunk[Byte], IDContext) =
    val newId   = idTokenBytes(id)
    val patched = chunk.take(from) ++ Chunk.array(newId) ++ chunk.drop(to)
    (patched, IDContext(id, from, from + newId.length))

  /**
   * Builds a response from raw JSON bytes by splicing `id` at the recorded `"id":value` byte
   * `bounds`, without re-parsing the payload.
   */
  def withId(
      bytes: Array[Byte],
      bounds: (Int, Int),
      id: RequestID,
      metadata: Option[Chunk[Byte]] = None
  ): Chunk[ResponseFrame] =
    val (patched, ctx) = spliceId(Chunk.array(bytes), bounds._1, bounds._2, id)
    Chunk(ResponseFrame.Header(Chunk.empty), ResponseFrame.BodyEnd(patched, Some(ctx), metadata))

  /**
   * Rewrites a single JSON-RPC object's `"id"` from `expectedId` to `targetId`:
   *   - `targetId == expectedId`: zero-overhead identity.
   *   - ID-first `Header` with valid bounds: splices `Header` immediately and streams `Body` zero-copy.
   *   - ID-last / mid-stream ID: streams chunks marked `mayContainId = false` zero-copy and only
   *     buffers from the first frame where `"id"` may begin until the frame carrying the completed
   *     [[IDContext]], then splices and streams any remaining tail zero-copy.
   *   - Split-ID / error frames: buffers until `BodyEnd`/`ErrorBodyEnd`, concatenates zero-copy via
   *     `Chunk.concat`, and splices via [[spliceId]].
   */
  def rewriteId[F[_]: RaiseThrowable](
      expectedId: RequestID,
      targetId: RequestID
  ): Pipe[F, ResponseFrame, ResponseFrame] =
    if targetId == expectedId then identity
    else
      def streamTail(s: Stream[F, ResponseFrame], ctx: IDContext): Pull[F, ResponseFrame, Unit] =
        s.pull.uncons1.flatMap:
          case Some((ResponseFrame.Body(b, _, _), rest)) =>
            Pull.output1(ResponseFrame.Body(b, Some(ctx), mayContainId = false)) >> streamTail(rest, ctx)
          case Some((ResponseFrame.BodyEnd(e, _, meta), rest)) =>
            Pull.output1(ResponseFrame.BodyEnd(e, Some(ctx), meta)) >> streamTail(rest, ctx)
          case Some((ResponseFrame.ErrorBodyEnd(e, _, err), rest)) =>
            Pull.output1(ResponseFrame.ErrorBodyEnd(e, Some(ctx), err)) >> streamTail(rest, ctx)
          case Some((f, rest)) =>
            Pull.output1(f) >> streamTail(rest, ctx)
          case None => Pull.done

      def spliceBuffered(
          frames: Vector[ResponseFrame],
          baseOffset: Long,
          bufferedBytes: Long,
          id: Option[IDContext]
      ): Option[(Chunk[Byte], IDContext)] =
        if baseOffset < 0 || bufferedBytes < 0 || bufferedBytes > Int.MaxValue then None
        else
          id.filter(_.value == expectedId)
            .flatMap: ctx =>
              val localFromL = ctx.from.toLong - baseOffset
              val localToL   = ctx.to.toLong - baseOffset
              if localFromL >= 0L && localFromL <= localToL && localToL <= bufferedBytes then
                val (patched, localNewCtx) =
                  spliceId(Chunk.concat(frames.map(_.bytes)), localFromL.toInt, localToL.toInt, targetId)
                val globalNewCtx = IDContext(targetId, ctx.from, ctx.from + (localNewCtx.to - localNewCtx.from))
                Some((patched, globalNewCtx))
              else None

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
              if headerEmitted then Pull.output1(ResponseFrame.BodyEnd(patched, Some(newCtx), end.metadata))
              else
                Pull.output(
                  Chunk(
                    ResponseFrame.Header(Chunk.empty, None, mayContainId = false),
                    ResponseFrame.BodyEnd(patched, Some(newCtx), end.metadata)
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
            Pull.output1(ResponseFrame.ErrorBodyEnd(patched, Some(newCtx), errEnd.error)) >>
              rest.drain.pull.echo
          case None if errEnd.id.isEmpty =>
            Stream.emits(all).pull.echo >> rest.drain.pull.echo
          case None =>
            Pull.raiseError[F](new IOException("cached upstream error response has invalid id bounds"))

      def streaming(
          s: Stream[F, ResponseFrame],
          streamedBytes: Long,
          headerEmitted: Boolean
      ): Pull[F, ResponseFrame, Unit] =
        s.pull.uncons1.flatMap:
          case Some((h @ ResponseFrame.Header(chunk, id, mayContainId), rest)) =>
            h.validHeaderId(expectedId) match
              case Some(ctx) =>
                val (patched, fCtx) = spliceId(chunk, ctx.from, ctx.to, targetId)
                Pull.output1(ResponseFrame.Header(patched, Some(fCtx), mayContainId = false)) >>
                  streamTail(rest, fCtx)
              case None if id.isEmpty && !mayContainId =>
                Pull.output1(h) >> streaming(rest, streamedBytes + chunk.size.toLong, headerEmitted = true)
              case None =>
                buffering(rest, Vector(h), streamedBytes, chunk.size.toLong, headerEmitted)

          case Some((b @ ResponseFrame.Body(chunk, None, false), rest)) =>
            Pull.output1(b) >> streaming(rest, streamedBytes + chunk.size.toLong, headerEmitted)

          case Some((b @ ResponseFrame.Body(chunk, Some(_), _), rest)) =>
            spliceBuffered(Vector(b), streamedBytes, chunk.size.toLong, b.id) match
              case Some((patched, newCtx)) =>
                Pull.output1(ResponseFrame.Body(patched, Some(newCtx), mayContainId = false)) >>
                  streamTail(rest, newCtx)
              case None =>
                Pull.raiseError[F](new IOException("cached upstream response has invalid id bounds"))

          case Some((end: ResponseFrame.BodyEnd, rest)) =>
            finishBodyEnd(Vector(end), end, streamedBytes, end.byteSize.toLong, headerEmitted, rest)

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
          case Some((b @ ResponseFrame.Body(chunk, None, false), rest)) =>
            // Entered another non-id member without seeing `"id"`: flush buffered frames and resume O(1) streaming.
            val nextHeaderEmitted = headerEmitted || acc.headOption.exists(_.isInstanceOf[ResponseFrame.Header])
            Stream.emits(acc :+ b).pull.echo >>
              streaming(rest, baseOffset + bufferedBytes + chunk.size.toLong, nextHeaderEmitted)

          case Some((b @ ResponseFrame.Body(chunk, Some(_), _), rest)) =>
            val all   = acc :+ b
            val total = bufferedBytes + chunk.size.toLong
            spliceBuffered(all, baseOffset, total, b.id) match
              case Some((patched, newCtx)) =>
                val out =
                  if headerEmitted then Pull.output1(ResponseFrame.Body(patched, Some(newCtx), mayContainId = false))
                  else Pull.output1(ResponseFrame.Header(patched, Some(newCtx), mayContainId = false))
                out >> streamTail(rest, newCtx)
              case None =>
                Pull.raiseError[F](new IOException("cached upstream response has invalid id bounds"))

          case Some((end: ResponseFrame.BodyEnd, rest)) =>
            finishBodyEnd(acc :+ end, end, baseOffset, bufferedBytes + end.byteSize.toLong, headerEmitted, rest)

          case Some((errEnd: ResponseFrame.ErrorBodyEnd, rest)) =>
            finishErrorBodyEnd(acc :+ errEnd, errEnd, baseOffset, bufferedBytes + errEnd.byteSize.toLong, rest)

          case Some((f, rest)) =>
            buffering(rest, acc :+ f, baseOffset, bufferedBytes + f.byteSize.toLong, headerEmitted)

          case None => Pull.done

      in => streaming(in, 0L, headerEmitted = false).stream

  def errorResponse(id: RequestID, error: JrpcError, source: ErrorSource): ResponseFrame.ErrorBodyEnd =
    val idJson = id match
      case RequestID.Num(v) => Json.fromInt(v)
      case RequestID.Txt(v) => Json.fromString(v)
    val json    = Json.obj("jsonrpc" -> Json.fromString("2.0"), "id" -> idJson, "error" -> error.asJson)
    val raw     = json.noSpaces.getBytes("UTF-8")
    val idToken = idTokenBytes(id)
    val idFrom  = """{"jsonrpc":"2.0",""".length
    val idTo    = idFrom + idToken.length
    val idCtx   =
      if idTo <= raw.length && java.util.Arrays.equals(raw, idFrom, idTo, idToken, 0, idToken.length) then
        IDContext(id, idFrom, idTo)
      else IDContext(id, 0, 0)
    ResponseFrame.ErrorBodyEnd(
      Chunk.array(raw),
      Some(idCtx),
      ErrorContext(source, Some(error.code), Some(error.message))
    )
