// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package cache

import fs2.Chunk
import munit.FunSuite

class ResponseIdRewriterTest extends FunSuite:

  private def bytesOf(frames: Vector[ResponseFrame]): String =
    new String(frames.foldLeft(Chunk.empty[Byte])(_ ++ _.bytes).toArray, "UTF-8")

  test("validBounds rejects negative, inverted, and out-of-range spans") {
    assert(ResponseIdRewriter.validBounds(0, 5, 10))
    assert(ResponseIdRewriter.validBounds(5, 5, 10))
    assert(ResponseIdRewriter.validBounds(0, 10, 10))
    assert(!ResponseIdRewriter.validBounds(-1, 5, 10))
    assert(!ResponseIdRewriter.validBounds(6, 5, 10))
    assert(!ResponseIdRewriter.validBounds(0, 11, 10))
  }

  test("spliceIdAcrossFrames rewrites ID-first in Header and keeps Body chunks zero-copy") {
    val h      = """{"jsonrpc":"2.0","id":1,"result":"""".getBytes("UTF-8")
    val b      = ("x" * 64).getBytes("UTF-8")
    val e      = """"}""".getBytes("UTF-8")
    val bChunk = Chunk.array(b)
    val full   = h ++ b ++ e
    val ctx    = Fixtures.idContextOf(full, RequestID.Num(1))

    val frames = Vector[ResponseFrame](
      ResponseFrame.Header(Chunk.array(h), Some(ctx)),
      ResponseFrame.Body(bChunk),
      ResponseFrame.BodyEnd(Chunk.array(e), Some(ctx))
    )

    val out = ResponseIdRewriter.spliceIdAcrossFrames(frames, ctx.from, ctx.to, RequestID.Txt("req-99"), None)
    assertEquals(bytesOf(out), s"""{"jsonrpc":"2.0","id":"req-99","result":"${"x" * 64}"}""")
    // Untouched Body chunk must be the exact same Chunk reference (zero-copy)
    assert(out(1).bytes eq bChunk)
  }

  test("spliceIdAcrossFrames rewrites ID split across 3 separate frames (Header + Body + BodyEnd)") {
    val f0   = """{"jsonrpc":"2.0","result":"ok","i""".getBytes("UTF-8")
    val f1   = """d":12""".getBytes("UTF-8")
    val f2   = """3}""".getBytes("UTF-8")
    val full = f0 ++ f1 ++ f2
    val ctx  = Fixtures.idContextOf(full, RequestID.Num(123))

    val frames = Vector[ResponseFrame](
      ResponseFrame.Header(Chunk.array(f0), None),
      ResponseFrame.Body(Chunk.array(f1)),
      ResponseFrame.BodyEnd(Chunk.array(f2), Some(ctx))
    )

    val out = ResponseIdRewriter.spliceIdAcrossFrames(frames, ctx.from, ctx.to, RequestID.Num(9999), None)
    assertEquals(bytesOf(out), """{"jsonrpc":"2.0","result":"ok","id":9999}""")
  }

  test("spliceIdAcrossFrames rewrites ID split across 1-byte chunks") {
    val full = """{"jsonrpc":"2.0","result":1,"id":"abc-123"}""".getBytes("UTF-8")
    val ctx  = Fixtures.idContextOf(full, RequestID.Txt("abc-123"))

    val frames: Vector[ResponseFrame] =
      Vector(ResponseFrame.Header(Chunk.array(full.take(1)), None)) ++
        full.slice(1, full.length - 1).toVector.map(b => ResponseFrame.Body(Chunk.singleton(b))) :+
        ResponseFrame.BodyEnd(Chunk.array(full.takeRight(1)), Some(ctx))

    val out = ResponseIdRewriter.spliceIdAcrossFrames(frames, ctx.from, ctx.to, RequestID.Num(7), None)
    assertEquals(bytesOf(out), """{"jsonrpc":"2.0","result":1,"id":7}""")
  }
