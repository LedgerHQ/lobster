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
  case Header(chunk: Chunk[Byte], id: Option[IDContext] = None)
  case Body(chunk: Chunk[Byte])
  case BodyEnd(chunk: Chunk[Byte], id: Option[IDContext], metadata: Option[Chunk[Byte]] = None)
  case ErrorHeader(chunk: Chunk[Byte], error: ErrorContext)
  case ErrorBody(chunk: Chunk[Byte], error: ErrorContext)
  case ErrorBodyEnd(chunk: Chunk[Byte], id: Option[IDContext], error: ErrorContext)

  def isError: Boolean = this match
    case _: ErrorHeader | _: ErrorBody | _: ErrorBodyEnd => true
    case _                                               => false

  def bytes: Chunk[Byte] = this match
    case Header(chunk, _)          => chunk
    case Body(chunk)               => chunk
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
    case Header(h, Some(ctx)) if ctx.value == expectedId && ctx.isValidFor(h.size) => Some(ctx)
    case _                                                                         => None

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

  private final case class SpliceAcc(out: Vector[ResponseFrame], offset: Int, inserted: Boolean)

  /**
   * Rewrites the `[from, to)` byte span across `frames` with `"id":<id>` without flattening the
   * entire response into a contiguous `Array[Byte]`. Chunks outside `[from, to)` are preserved
   * zero-copy, and `"id"` tokens split across 2+ frame boundaries are spliced seamlessly.
   */
  def spliceIdAcrossFrames(
      frames: Vector[ResponseFrame],
      from: Int,
      to: Int,
      id: RequestID,
      metadata: Option[Chunk[Byte]] = None
  ): Vector[ResponseFrame] =
    val newIdBytes = idTokenBytes(id)
    val newIdChunk = Chunk.array(newIdBytes)
    val newCtx     = IDContext(id, from, from + newIdBytes.length)

    frames
      .foldLeft(SpliceAcc(Vector.empty, offset = 0, inserted = false)) { (acc, frame) =>
        val c        = frame.bytes
        val fStart   = acc.offset
        val fEnd     = fStart + c.size
        val overlaps =
          if from == to then !acc.inserted && fStart <= from && from <= fEnd
          else fEnd > from && fStart < to

        val (patched, nextInserted) =
          if !overlaps then (c, acc.inserted)
          else
            val prefix = if fStart < from then c.take(from - fStart) else Chunk.empty
            val mid    = if !acc.inserted then newIdChunk else Chunk.empty
            val suffix = if fEnd > to then c.drop(to - fStart) else Chunk.empty
            (prefix ++ mid ++ suffix, true)

        val rebuilt: ResponseFrame = frame match
          case _: ResponseFrame.Header =>
            val headerCtx = if from >= fStart && to <= fEnd then Some(newCtx) else None
            ResponseFrame.Header(patched, headerCtx)
          case _: ResponseFrame.Body =>
            ResponseFrame.Body(patched)
          case ResponseFrame.BodyEnd(_, _, meta) =>
            ResponseFrame.BodyEnd(patched, Some(newCtx), metadata.orElse(meta))
          case ResponseFrame.ErrorHeader(_, err) =>
            ResponseFrame.ErrorHeader(patched, err)
          case ResponseFrame.ErrorBody(_, err) =>
            ResponseFrame.ErrorBody(patched, err)
          case ResponseFrame.ErrorBodyEnd(_, _, err) =>
            ResponseFrame.ErrorBodyEnd(patched, Some(newCtx), err)

        SpliceAcc(acc.out :+ rebuilt, fEnd, nextInserted)
      }
      .out

  def flattenBytes(frames: Vector[ResponseFrame], size: Int): Array[Byte] =
    val out = new Array[Byte](size)
    frames.foldLeft(0) { (pos, f) =>
      val c = f.bytes
      c.copyToArray(out, pos)
      pos + c.size
    }
    out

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
   *   - ID-last / split-ID / error frames: buffers until `BodyEnd`/`ErrorBodyEnd`, then splices
   *     across frames via [[spliceIdAcrossFrames]] (zero-copy on untouched chunks).
   */
  def rewriteId[F[_]: RaiseThrowable](
      expectedId: RequestID,
      targetId: RequestID
  ): Pipe[F, ResponseFrame, ResponseFrame] =
    if targetId == expectedId then identity
    else
      def streamTail(s: Stream[F, ResponseFrame], ctx: IDContext): Pull[F, ResponseFrame, Unit] =
        s.pull.uncons1.flatMap:
          case Some((ResponseFrame.BodyEnd(e, _, meta), rest)) =>
            Pull.output1(ResponseFrame.BodyEnd(e, Some(ctx), meta)) >> streamTail(rest, ctx)
          case Some((ResponseFrame.ErrorBodyEnd(e, _, err), rest)) =>
            Pull.output1(ResponseFrame.ErrorBodyEnd(e, Some(ctx), err)) >> streamTail(rest, ctx)
          case Some((f, rest)) =>
            Pull.output1(f) >> streamTail(rest, ctx)
          case None => Pull.done

      def bufferUntilEnd(
          s: Stream[F, ResponseFrame],
          acc: Vector[ResponseFrame],
          totalBytes: Long
      ): Pull[F, ResponseFrame, Unit] =
        s.pull.uncons1.flatMap:
          case Some((end: ResponseFrame.BodyEnd, rest)) =>
            val all   = acc :+ end
            val total = totalBytes + end.byteSize
            end.validId(total, expectedId) match
              case Some(ctx) =>
                Stream.emits(spliceIdAcrossFrames(all, ctx.from, ctx.to, targetId, end.metadata)).pull.echo >>
                  rest.drain.pull.echo
              case None =>
                Pull.raiseError[F](new IOException("cached upstream response has invalid id bounds"))
          case Some((errEnd: ResponseFrame.ErrorBodyEnd, rest)) =>
            val all   = acc :+ errEnd
            val total = totalBytes + errEnd.byteSize
            errEnd.validId(total, expectedId) match
              case Some(ctx) =>
                Stream.emits(spliceIdAcrossFrames(all, ctx.from, ctx.to, targetId, None)).pull.echo >>
                  rest.drain.pull.echo
              case None if errEnd.id.isEmpty =>
                Stream.emits(all).pull.echo >> rest.drain.pull.echo
              case None =>
                Pull.raiseError[F](new IOException("cached upstream error response has invalid id bounds"))
          case Some((f, rest)) =>
            bufferUntilEnd(rest, acc :+ f, totalBytes + f.byteSize)
          case None => Pull.done

      in =>
        in.pull.uncons1
          .flatMap:
            case Some((first, rest)) =>
              first.validHeaderId(expectedId) match
                case Some(ctx) =>
                  val (patched, fCtx) = spliceId(first.bytes, ctx.from, ctx.to, targetId)
                  Pull.output1(ResponseFrame.Header(patched, Some(fCtx))) >> streamTail(rest, fCtx)
                case None =>
                  bufferUntilEnd(Stream.emit(first) ++ rest, Vector.empty, 0L)
            case None => Pull.done
          .stream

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
