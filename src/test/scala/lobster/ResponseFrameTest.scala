// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import fs2.Chunk
import munit.FunSuite

class ResponseFrameTest extends FunSuite:

  private def bytesOf(frames: Vector[ResponseFrame]): String =
    new String(frames.foldLeft(Chunk.empty[Byte])(_ ++ _.bytes).toArray, "UTF-8")

  test("IDContext.validBounds rejects negative, inverted, and out-of-range spans") {
    assert(IDContext.validBounds(0, 5, 10))
    assert(IDContext.validBounds(5, 5, 10))
    assert(IDContext.validBounds(0, 10, 10))
    assert(!IDContext.validBounds(-1, 5, 10))
    assert(!IDContext.validBounds(6, 5, 10))
    assert(!IDContext.validBounds(0, 11, 10))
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

    val out = ResponseFrame.spliceIdAcrossFrames(frames, ctx.from, ctx.to, RequestID.Txt("req-99"))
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

    val out = ResponseFrame.spliceIdAcrossFrames(frames, ctx.from, ctx.to, RequestID.Num(9999))
    assertEquals(bytesOf(out), """{"jsonrpc":"2.0","result":"ok","id":9999}""")
  }

  test("spliceIdAcrossFrames rewrites ID split across 1-byte chunks") {
    val full = """{"jsonrpc":"2.0","result":1,"id":"abc-123"}""".getBytes("UTF-8")
    val ctx  = Fixtures.idContextOf(full, RequestID.Txt("abc-123"))

    val frames: Vector[ResponseFrame] =
      Vector(ResponseFrame.Header(Chunk.array(full.take(1)), None)) ++
        full.slice(1, full.length - 1).toVector.map(b => ResponseFrame.Body(Chunk.singleton(b))) :+
        ResponseFrame.BodyEnd(Chunk.array(full.takeRight(1)), Some(ctx))

    val out = ResponseFrame.spliceIdAcrossFrames(frames, ctx.from, ctx.to, RequestID.Num(7))
    assertEquals(bytesOf(out), """{"jsonrpc":"2.0","result":1,"id":7}""")
  }

  test("spliceIdAcrossFrames handles empty chunks without losing bytes or metadata") {
    val body = """{"jsonrpc":"2.0","id":1,"result":"ok"}""".getBytes("UTF-8")
    val ctx  = Fixtures.idContextOf(body, RequestID.Num(1))
    val meta = Chunk.array(""", "__meta": 1""".getBytes("UTF-8"))

    val frames = Vector[ResponseFrame](
      ResponseFrame.Header(Chunk.empty, None),
      ResponseFrame.Body(Chunk.empty),
      ResponseFrame.Body(Chunk.array(body)),
      ResponseFrame.Body(Chunk.empty),
      ResponseFrame.BodyEnd(Chunk.empty, Some(ctx), Some(meta))
    )

    val out = ResponseFrame.spliceIdAcrossFrames(frames, ctx.from, ctx.to, RequestID.Num(42))
    assertEquals(bytesOf(out), """{"jsonrpc":"2.0","id":42,"result":"ok"}""")
    out.last match
      case ResponseFrame.BodyEnd(_, Some(outCtx), outMeta) =>
        assertEquals(outCtx.value, RequestID.Num(42))
        assertEquals(outMeta, Some(meta))
      case other => fail(s"expected BodyEnd, got $other")
  }

  test("spliceIdAcrossFrames handles ID at offset 0") {
    val full   = """"id":1,"result":"ok"""".getBytes("UTF-8")
    val frames = Vector[ResponseFrame](
      ResponseFrame.Header(Chunk.array(full.take(6)), Some(IDContext(RequestID.Num(1), 0, 6))),
      ResponseFrame.BodyEnd(Chunk.array(full.drop(6)), Some(IDContext(RequestID.Num(1), 0, 6)))
    )

    val out = ResponseFrame.spliceIdAcrossFrames(frames, 0, 6, RequestID.Txt("zero"))
    assertEquals(bytesOf(out), """"id":"zero","result":"ok"""")
    out.head match
      case ResponseFrame.Header(_, Some(hCtx)) =>
        assertEquals(hCtx, IDContext(RequestID.Txt("zero"), 0, """"id":"zero"""".length))
      case other => fail(s"expected Header with IDContext, got $other")
  }

  test("spliceIdAcrossFrames rewrites ID spanning 2 chunks (Header+Body and Body+BodyEnd)") {
    // Case 1: Header + Body
    val h1   = """{"jsonrpc":"2.0","i""".getBytes("UTF-8")
    val b1   = """d":10,"result":1""".getBytes("UTF-8")
    val e1   = """}""".getBytes("UTF-8")
    val ctx1 = Fixtures.idContextOf(h1 ++ b1 ++ e1, RequestID.Num(10))
    val out1 = ResponseFrame.spliceIdAcrossFrames(
      Vector(
        ResponseFrame.Header(Chunk.array(h1), None),
        ResponseFrame.Body(Chunk.array(b1)),
        ResponseFrame.BodyEnd(Chunk.array(e1), Some(ctx1))
      ),
      ctx1.from,
      ctx1.to,
      RequestID.Txt("two-chunks")
    )
    assertEquals(bytesOf(out1), """{"jsonrpc":"2.0","id":"two-chunks","result":1}""")
    // Header did not contain full ID span, so headerCtx must be None
    out1.head match
      case ResponseFrame.Header(_, None) => ()
      case other                         => fail(s"expected Header with None id, got $other")

    // Case 2: Body + BodyEnd
    val h2   = """{"jsonrpc":"2.0","result":1,""".getBytes("UTF-8")
    val b2   = """"id"""".getBytes("UTF-8")
    val e2   = """:10}""".getBytes("UTF-8")
    val ctx2 = Fixtures.idContextOf(h2 ++ b2 ++ e2, RequestID.Num(10))
    val h2c  = Chunk.array(h2)
    val out2 = ResponseFrame.spliceIdAcrossFrames(
      Vector(
        ResponseFrame.Header(h2c, None),
        ResponseFrame.Body(Chunk.array(b2)),
        ResponseFrame.BodyEnd(Chunk.array(e2), Some(ctx2))
      ),
      ctx2.from,
      ctx2.to,
      RequestID.Num(99)
    )
    assertEquals(bytesOf(out2), """{"jsonrpc":"2.0","result":1,"id":99}""")
    assert(out2.head.bytes eq h2c)
  }

  test("spliceIdAcrossFrames converts numeric <-> string IDs including escaped characters") {
    val numFull = """{"jsonrpc":"2.0","id":1,"result":true}""".getBytes("UTF-8")
    val numCtx  = Fixtures.idContextOf(numFull, RequestID.Num(1))
    val special = RequestID.Txt("""a"b\c""")

    val toStr = ResponseFrame.spliceIdAcrossFrames(
      Vector(ResponseFrame.BodyEnd(Chunk.array(numFull), Some(numCtx))),
      numCtx.from,
      numCtx.to,
      special
    )
    val strJson = """{"jsonrpc":"2.0","id":"a\"b\\c","result":true}"""
    assertEquals(bytesOf(toStr), strJson)

    val strCtx    = toStr.head.asInstanceOf[ResponseFrame.BodyEnd].id.get
    val backToNum = ResponseFrame.spliceIdAcrossFrames(
      toStr,
      strCtx.from,
      strCtx.to,
      RequestID.Num(777)
    )
    assertEquals(bytesOf(backToNum), """{"jsonrpc":"2.0","id":777,"result":true}""")
  }

  test("spliceIdAcrossFrames handles zero-width from == to insertion") {
    val h      = """{"jsonrpc":"2.0",""".getBytes("UTF-8")
    val e      = ""","result":1}""".getBytes("UTF-8")
    val frames = Vector[ResponseFrame](
      ResponseFrame.Header(Chunk.array(h), None),
      ResponseFrame.BodyEnd(Chunk.array(e), None)
    )

    // Insert at exact boundary between Header and BodyEnd (offset == h.length)
    val out = ResponseFrame.spliceIdAcrossFrames(frames, h.length, h.length, RequestID.Num(5))
    assertEquals(bytesOf(out), """{"jsonrpc":"2.0","id":5,"result":1}""")
  }

  test("spliceIdAcrossFrames preserves or overrides BodyEnd metadata") {
    val full      = """{"jsonrpc":"2.0","id":1,"result":1}""".getBytes("UTF-8")
    val ctx       = Fixtures.idContextOf(full, RequestID.Num(1))
    val existing  = Chunk.array(""", "existing": true""".getBytes("UTF-8"))
    val overrideM = Chunk.array(""", "override": true""".getBytes("UTF-8"))
    val frames    = Vector[ResponseFrame](ResponseFrame.BodyEnd(Chunk.array(full), Some(ctx), Some(existing)))

    val preserved = ResponseFrame.spliceIdAcrossFrames(frames, ctx.from, ctx.to, RequestID.Num(2), metadata = None)
    assertEquals(preserved.head.asInstanceOf[ResponseFrame.BodyEnd].metadata, Some(existing))

    val overridden =
      ResponseFrame.spliceIdAcrossFrames(frames, ctx.from, ctx.to, RequestID.Num(2), metadata = Some(overrideM))
    assertEquals(overridden.head.asInstanceOf[ResponseFrame.BodyEnd].metadata, Some(overrideM))
  }

  test("spliceIdAcrossFrames preserves zero-copy references on all untouched Body chunks") {
    val h    = """{"jsonrpc":"2.0","result":[""".getBytes("UTF-8")
    val b1   = Chunk.array("""1,2,3,""".getBytes("UTF-8"))
    val b2   = Chunk.array("""4,5,6""".getBytes("UTF-8"))
    val e    = """],"id":1}""".getBytes("UTF-8")
    val full = h ++ b1.toArray ++ b2.toArray ++ e
    val ctx  = Fixtures.idContextOf(full, RequestID.Num(1))

    val hChunk = Chunk.array(h)
    val frames = Vector[ResponseFrame](
      ResponseFrame.Header(hChunk, None),
      ResponseFrame.Body(b1),
      ResponseFrame.Body(b2),
      ResponseFrame.BodyEnd(Chunk.array(e), Some(ctx))
    )

    val out = ResponseFrame.spliceIdAcrossFrames(frames, ctx.from, ctx.to, RequestID.Num(8))
    assertEquals(bytesOf(out), """{"jsonrpc":"2.0","result":[1,2,3,4,5,6],"id":8}""")
    assert(out(0).bytes eq hChunk)
    assert(out(1).bytes eq b1)
    assert(out(2).bytes eq b2)
  }

  test("validHeaderId and BodyEnd.validId reject mismatched id, bad bounds, and overflowed totalBytes") {
    val h    = """{"jsonrpc":"2.0","id":1,"result":1}""".getBytes("UTF-8")
    val good = Fixtures.idContextOf(h, RequestID.Num(1))

    assertEquals(ResponseFrame.Header(Chunk.array(h), Some(good)).validHeaderId(RequestID.Num(1)), Some(good))
    assertEquals(ResponseFrame.Header(Chunk.array(h), Some(good)).validHeaderId(RequestID.Num(2)), None)
    assertEquals(
      ResponseFrame.Header(Chunk.array(h), Some(IDContext(RequestID.Num(1), -1, 5))).validHeaderId(RequestID.Num(1)),
      None
    )
    assertEquals(
      ResponseFrame.Header(Chunk.array(h), Some(IDContext(RequestID.Num(1), 10, 5))).validHeaderId(RequestID.Num(1)),
      None
    )
    assertEquals(
      ResponseFrame
        .Header(Chunk.array(h), Some(IDContext(RequestID.Num(1), 0, h.length + 1)))
        .validHeaderId(RequestID.Num(1)),
      None
    )
    assertEquals(ResponseFrame.Body(Chunk.array(h)).validHeaderId(RequestID.Num(1)), None)

    val end: ResponseFrame.BodyEnd = ResponseFrame.BodyEnd(Chunk.array(h), Some(good))
    assertEquals(end.validId(h.length.toLong, RequestID.Num(1)), Some(good))
    assertEquals(end.validId(h.length.toLong, RequestID.Num(2)), None)
    assertEquals(end.validId(-1L, RequestID.Num(1)), None)
    assertEquals(end.validId(Int.MaxValue.toLong + 1L, RequestID.Num(1)), None)
  }

  test("rewriteId handles identity, ID-first zero-copy, ID-last split, errors, and invalid bounds") {
    import fs2.Fallible
    import fs2.Stream

    def run(frames: List[ResponseFrame], from: RequestID, to: RequestID): Either[Throwable, Vector[ResponseFrame]] =
      Stream.emits(frames).covary[Fallible].through(ResponseFrame.rewriteId(from, to)).compile.toVector

    // 1. ID-first streams Body chunks zero-copy
    val h1   = """{"jsonrpc":"2.0","id":1,"result":"""".getBytes("UTF-8")
    val b1   = Chunk.array("hello".getBytes("UTF-8"))
    val e1   = """"}""".getBytes("UTF-8")
    val hCtx = Fixtures.idContextOf(h1, RequestID.Num(1))
    val eCtx = Fixtures.idContextOf(h1 ++ b1.toArray ++ e1, RequestID.Num(1))
    val f1   = List(
      ResponseFrame.Header(Chunk.array(h1), Some(hCtx)),
      ResponseFrame.Body(b1),
      ResponseFrame.BodyEnd(Chunk.array(e1), Some(eCtx))
    )
    val idFirst = run(f1, RequestID.Num(1), RequestID.Num(2)).toTry.get
    assertEquals(bytesOf(idFirst), """{"jsonrpc":"2.0","id":2,"result":"hello"}""")
    assert(idFirst(1).bytes eq b1)

    // 2. Identity returns exact frames untouched
    val same = run(f1, RequestID.Num(1), RequestID.Num(1)).toTry.get
    assertEquals(same, f1.toVector)

    // 3. ID-last split across 3 chunks
    val s0     = """{"jsonrpc":"2.0","result":"ok","i""".getBytes("UTF-8")
    val s1     = """d":""".getBytes("UTF-8")
    val s2     = """1}""".getBytes("UTF-8")
    val sCtx   = Fixtures.idContextOf(s0 ++ s1 ++ s2, RequestID.Num(1))
    val idLast = run(
      List(
        ResponseFrame.Header(Chunk.array(s0), None),
        ResponseFrame.Body(Chunk.array(s1)),
        ResponseFrame.BodyEnd(Chunk.array(s2), Some(sCtx))
      ),
      RequestID.Num(1),
      RequestID.Txt("three")
    ).toTry.get
    assertEquals(bytesOf(idLast), """{"jsonrpc":"2.0","result":"ok","id":"three"}""")

    // 4. Error response splices ID
    val errFrame = ResponseFrame.lobsterErrorResponse(RequestID.Num(1), JrpcError(-32000, "err", None))
    val errOut   = run(List(errFrame), RequestID.Num(1), RequestID.Num(9)).toTry.get
    assert(errOut.head.isError)
    assert(bytesOf(errOut).contains(""""id":9"""))

    // 5. Invalid bounds on BodyEnd or ErrorBodyEnd raises IOException
    val badEnd = ResponseFrame.BodyEnd(Chunk.array(h1), Some(IDContext(RequestID.Num(1), 0, h1.length + 10)))
    assert(run(List(badEnd), RequestID.Num(1), RequestID.Num(2)).left.exists(_.isInstanceOf[java.io.IOException]))
    val badErrEnd = errFrame.copy(id = Some(IDContext(RequestID.Num(1), 0, errFrame.bytes.size + 10)))
    assert(run(List(badErrEnd), RequestID.Num(1), RequestID.Num(2)).left.exists(_.isInstanceOf[java.io.IOException]))

    // 6. Trailing stream error after ID-last BodyEnd is propagated (not swallowed)
    val boom         = new IllegalStateException("trailing-boom")
    val withTrailErr = (Stream
      .emits(
        List(
          ResponseFrame.Header(Chunk.array(s0), None),
          ResponseFrame.Body(Chunk.array(s1)),
          ResponseFrame.BodyEnd(Chunk.array(s2), Some(sCtx))
        )
      )
      .covary[Fallible] ++ Stream.raiseError[Fallible](boom))
      .through(ResponseFrame.rewriteId(RequestID.Num(1), RequestID.Num(7)))
      .compile
      .toVector
    assertEquals(withTrailErr, Left(boom))
  }

  test("flattenBytes concatenates frame chunks accurately including empty chunks") {
    val frames = Vector[ResponseFrame](
      ResponseFrame.Header(Chunk.empty, None),
      ResponseFrame.Body(Chunk.array("abc".getBytes("UTF-8"))),
      ResponseFrame.Body(Chunk.empty),
      ResponseFrame.BodyEnd(Chunk.array("defg".getBytes("UTF-8")), None)
    )
    val flat = ResponseFrame.flattenBytes(frames, 7)
    assertEquals(new String(flat, "UTF-8"), "abcdefg")
  }

  test("errorResponse computes valid IDContext bounds for Num and escaped Txt IDs") {
    val err = JrpcError(-32603, "internal", None)

    val numFrame = ResponseFrame.lobsterErrorResponse(RequestID.Num(42), err)
    val numCtx   = numFrame.id.getOrElse(fail("expected IDContext"))
    val numBytes = numFrame.bytes.toArray
    assert(numCtx.isValidFor(numBytes.length))
    assertEquals(new String(numBytes.slice(numCtx.from, numCtx.to), "UTF-8"), """"id":42""")

    val txtId    = RequestID.Txt("""x"y\z""")
    val txtFrame = ResponseFrame.policyErrorResponse(txtId, err)
    val txtCtx   = txtFrame.id.getOrElse(fail("expected IDContext"))
    val txtBytes = txtFrame.bytes.toArray
    assert(txtCtx.isValidFor(txtBytes.length))
    assertEquals(new String(txtBytes.slice(txtCtx.from, txtCtx.to), "UTF-8"), """"id":"x\"y\\z"""")
  }

  test("rewriteId handles multi-frame errors and ErrorBodyEnd with id = None") {
    import fs2.Fallible
    import fs2.Stream

    def run(frames: List[ResponseFrame], from: RequestID, to: RequestID): Either[Throwable, Vector[ResponseFrame]] =
      Stream.emits(frames).covary[Fallible].through(ResponseFrame.rewriteId(from, to)).compile.toVector

    val errCtx = ErrorContext(ErrorSource.Node, Some(-32000), Some("boom"))
    val eh     = """{"jsonrpc":"2.0","error":{"code":-32000,""".getBytes("UTF-8")
    val eb     = """"message":"boom"},"i""".getBytes("UTF-8")
    val ee     = """d":1}""".getBytes("UTF-8")
    val idCtx  = Fixtures.idContextOf(eh ++ eb ++ ee, RequestID.Num(1))

    val multiErr = run(
      List(
        ResponseFrame.ErrorHeader(Chunk.array(eh), errCtx),
        ResponseFrame.ErrorBody(Chunk.array(eb), errCtx),
        ResponseFrame.ErrorBodyEnd(Chunk.array(ee), Some(idCtx), errCtx)
      ),
      RequestID.Num(1),
      RequestID.Txt("err-9")
    ).toTry.get
    assertEquals(multiErr.size, 3)
    assert(multiErr.forall(_.isError))
    assertEquals(bytesOf(multiErr), """{"jsonrpc":"2.0","error":{"code":-32000,"message":"boom"},"id":"err-9"}""")

    // ErrorBodyEnd with id = None (e.g. JSON-RPC "id": null) passes through untouched
    val nullIdBytes = """{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse"}}""".getBytes("UTF-8")
    val nullIdEnd   = ResponseFrame.ErrorBodyEnd(Chunk.array(nullIdBytes), None, errCtx)
    val nullIdOut   = run(List(nullIdEnd), RequestID.Num(1), RequestID.Num(2)).toTry.get
    assertEquals(nullIdOut, Vector(nullIdEnd))
  }

  test("rewriteId handles empty and truncated streams without BodyEnd") {
    import fs2.Fallible
    import fs2.Stream

    def run(frames: List[ResponseFrame], from: RequestID, to: RequestID): Either[Throwable, Vector[ResponseFrame]] =
      Stream.emits(frames).covary[Fallible].through(ResponseFrame.rewriteId(from, to)).compile.toVector

    assertEquals(run(Nil, RequestID.Num(1), RequestID.Num(2)), Right(Vector.empty))

    // Truncated ID-last stream (Header + Body, no BodyEnd) terminates empty without throwing
    val truncated = List(
      ResponseFrame.Header(Chunk.array("""{"jsonrpc":"2.0","result":1""".getBytes("UTF-8")), None),
      ResponseFrame.Body(Chunk.array(""","more":2""".getBytes("UTF-8")))
    )
    assertEquals(run(truncated, RequestID.Num(1), RequestID.Num(2)), Right(Vector.empty))
  }
