// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package cache

import fs2.Chunk
import io.circe.Json

/**
 * Pure JSON-RPC `"id"` validation and frame-level splicing utilities.
 *
 * Operates without assuming where `"id"` appears in the JSON object:
 *   - If a `Header` frame carries an [[IDContext]] whose bounds lie entirely within that frame,
 *     callers can splice it immediately and stream subsequent `Body` frames zero-copy.
 *   - Otherwise (ID-last, or `"id"` split across 2+ frames), [[spliceIdAcrossFrames]] rewrites the
 *     `[from, to)` byte span across the complete frame sequence while keeping untouched chunks
 *     zero-copy.
 */
object ResponseIdRewriter:

  def validBounds(from: Int, to: Int, size: Int): Boolean =
    from >= 0 && from <= to && to <= size

  def validHeaderId(frame: ResponseFrame, expectedId: RequestID): Option[IDContext] =
    frame match
      case ResponseFrame.Header(h, Some(ctx)) if ctx.value == expectedId && validBounds(ctx.from, ctx.to, h.size) =>
        Some(ctx)
      case _ => None

  def validBodyEndId(end: ResponseFrame.BodyEnd, totalBytes: Long, expectedId: RequestID): Option[IDContext] =
    if totalBytes < 0 || totalBytes > Int.MaxValue then None
    else end.id.filter(ctx => ctx.value == expectedId && validBounds(ctx.from, ctx.to, totalBytes.toInt))

  /**
   * Rewrites the `[from, to)` byte span across `frames` with `"id":<id>` without flattening the
   * entire response into a contiguous `Array[Byte]`. Chunks outside `[from, to)` are preserved
   * zero-copy.
   */
  def spliceIdAcrossFrames(
      frames: Vector[ResponseFrame],
      from: Int,
      to: Int,
      id: RequestID,
      metadata: Option[Chunk[Byte]]
  ): Vector[ResponseFrame] =
    val newIdBytes = id match
      case RequestID.Num(v) => s""""id":$v""".getBytes("UTF-8")
      case RequestID.Txt(v) => s""""id":${Json.fromString(v).noSpaces}""".getBytes("UTF-8")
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
