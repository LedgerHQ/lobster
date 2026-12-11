// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import fs2.Chunk
import io.circe.Json
import io.circe.syntax.*
import lobster.circe.given

final case class IDContext(value: RequestID, from: Int, to: Int):
  def isValidFor(size: Int): Boolean = IDContext.validBounds(from, to, size)

object IDContext:
  def validBounds(from: Int, to: Int, size: Int): Boolean =
    from >= 0 && from <= to && to <= size

// Where an error response comes from. The logs depend on it.
enum ErrorSource:
  case Node                     // the node answered with an error
  case EmptyResult              // the node answered with result: null (and no error object)
  case Lobster(message: String) // Lobster failed: timeout, node unreachable, ...
  case Policy                   // Lobster refused the method on purpose: Deny, MethodFilter

final case class ErrorContext(
    source: ErrorSource,
    code: Option[Int] = None,
    message: Option[String] = None
)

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

  extension (end: ResponseFrame.BodyEnd)
    def validId(totalBytes: Long, expectedId: RequestID): Option[IDContext] =
      if totalBytes < 0 || totalBytes > Int.MaxValue then None
      else end.id.filter(ctx => ctx.value == expectedId && ctx.isValidFor(totalBytes.toInt))

  def lobsterErrorResponse(id: RequestID, error: JrpcError): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.Lobster(error.message))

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

    val out      = Vector.newBuilder[ResponseFrame]
    var offset   = 0
    var inserted = false

    frames.foreach { frame =>
      val c      = frame.bytes
      val fStart = offset
      val fEnd   = offset + c.size
      offset = fEnd

      val overlaps =
        if from == to then !inserted && fStart <= from && from <= fEnd
        else fEnd > from && fStart < to

      val patched: Chunk[Byte] =
        if !overlaps then c
        else
          val prefix = if fStart < from then c.take(from - fStart) else Chunk.empty
          val mid    =
            if !inserted then
              inserted = true
              newIdChunk
            else Chunk.empty
          val suffix = if fEnd > to then c.drop(to - fStart) else Chunk.empty
          prefix ++ mid ++ suffix

      val rebuilt: ResponseFrame = frame match
        case _: ResponseFrame.Header =>
          val headerCtx = if from >= fStart && to <= fEnd then Some(newCtx) else None
          ResponseFrame.Header(patched, headerCtx)
        case _: ResponseFrame.Body =>
          ResponseFrame.Body(patched)
        case ResponseFrame.BodyEnd(_, _, meta) =>
          ResponseFrame.BodyEnd(patched, Some(newCtx), metadata.orElse(meta))
        case other =>
          other

      out += rebuilt
    }

    out.result()

  def flattenBytes(frames: Vector[ResponseFrame], size: Int): Array[Byte] =
    val out = new Array[Byte](size)
    var pos = 0
    frames.foreach { f =>
      val c = f.bytes
      c.copyToArray(out, pos)
      pos += c.size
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

  private def errorResponse(id: RequestID, error: JrpcError, source: ErrorSource): ResponseFrame.ErrorBodyEnd =
    val idJson = id match
      case RequestID.Num(v) => Json.fromInt(v)
      case RequestID.Txt(v) => Json.fromString(v)
    val json = Json.obj("jsonrpc" -> Json.fromString("2.0"), "id" -> idJson, "error" -> error.asJson)
    ResponseFrame.ErrorBodyEnd(
      Chunk.array(json.noSpaces.getBytes("UTF-8")),
      Some(IDContext(id, 0, 0)),
      ErrorContext(source, Some(error.code), Some(error.message))
    )
