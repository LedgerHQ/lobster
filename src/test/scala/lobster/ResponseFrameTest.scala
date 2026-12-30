// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.Deferred
import cats.effect.IO
import fs2.Chunk
import fs2.Fallible
import fs2.Stream
import java.io.IOException

class ResponseFrameTest extends munit.CatsEffectSuite:

  private def bytesOf(frames: Vector[ResponseFrame]): String =
    new String(Chunk.concat(frames.map(_.bytes)).toArray, "UTF-8")

  private def runRewrite(
      frames: List[ResponseFrame],
      from: RequestID,
      to: RequestID
  ): Either[Throwable, Vector[ResponseFrame]] =
    Stream.emits(frames).covary[Fallible].through(TestStream.rewriteId(from, to)).compile.toVector

  test("IDContext.validBounds rejects negative, inverted, and out-of-range spans") {
    assert(IDContext.validBounds(0, 5, 10))
    assert(IDContext.validBounds(5, 5, 10))
    assert(IDContext.validBounds(0, 10, 10))
    assert(!IDContext.validBounds(-1, 5, 10))
    assert(!IDContext.validBounds(6, 5, 10))
    assert(!IDContext.validBounds(0, 11, 10))
  }

  test("validHeaderId and BodyEnd.validId reject mismatched id, bad bounds, and overflowed totalBytes") {
    val h    = """{"jsonrpc":"2.0","id":1,"result":1}""".getBytes("UTF-8")
    val good = Fixtures.idContextOf(h, RequestID.Num(1))

    assertEquals(ResponseFrame.Header(Chunk.array(h), good).validHeaderId(RequestID.Num(1)), Some(good))
    assertEquals(ResponseFrame.Header(Chunk.array(h), good).validHeaderId(RequestID.Num(2)), None)
    assertEquals(
      ResponseFrame.Header(Chunk.array(h), IDContext(RequestID.Num(1), -1, 5)).validHeaderId(RequestID.Num(1)),
      None
    )
    assertEquals(
      ResponseFrame.Header(Chunk.array(h), IDContext(RequestID.Num(1), 10, 5)).validHeaderId(RequestID.Num(1)),
      None
    )
    assertEquals(
      ResponseFrame
        .Header(Chunk.array(h), IDContext(RequestID.Num(1), 0, h.length + 1))
        .validHeaderId(RequestID.Num(1)),
      None
    )
    assertEquals(ResponseFrame.Body(Chunk.array(h), IDContext.Pending).validHeaderId(RequestID.Num(1)), None)

    val end: ResponseFrame.BodyEnd = ResponseFrame.BodyEnd(Chunk.array(h), good)
    assertEquals(end.validId(h.length.toLong, RequestID.Num(1)), Some(good))
    assertEquals(end.validId(h.length.toLong, RequestID.Num(2)), None)
    assertEquals(end.validId(-1L, RequestID.Num(1)), None)
    assertEquals(end.validId(Int.MaxValue.toLong + 1L, RequestID.Num(1)), None)
  }

  test("errorResponse computes valid IDContext bounds for Num and escaped Txt IDs") {
    val err = JrpcError(-32603, "internal", None)

    val numFrame = ResponseFrame.lobsterErrorResponse(RequestID.Num(42), err)
    val numCtx   = numFrame.id match
      case f: IDContext.Found => f
      case IDContext.Absent   => fail("expected IDContext.Found")
    val numBytes = numFrame.bytes.toArray
    assert(numCtx.isValidFor(numBytes.length))
    assertEquals(new String(numBytes.slice(numCtx.from, numCtx.to), "UTF-8"), """"id":42""")

    val txtId    = RequestID.Txt("""x"y\z""")
    val txtFrame = ResponseFrame.policyErrorResponse(txtId, err)
    val txtCtx   = txtFrame.id match
      case f: IDContext.Found => f
      case IDContext.Absent   => fail("expected IDContext.Found")
    val txtBytes = txtFrame.bytes.toArray
    assert(txtCtx.isValidFor(txtBytes.length))
    assertEquals(new String(txtBytes.slice(txtCtx.from, txtCtx.to), "UTF-8"), """"id":"x\"y\\z"""")
  }

  test("rewriteId identity returns exact frames untouched") {
    val h1   = """{"jsonrpc":"2.0","id":1,"result":"""".getBytes("UTF-8")
    val b1   = Chunk.array("hello".getBytes("UTF-8"))
    val e1   = """"}""".getBytes("UTF-8")
    val hCtx = Fixtures.idContextOf(h1, RequestID.Num(1))
    val eCtx = Fixtures.idContextOf(h1 ++ b1.toArray ++ e1, RequestID.Num(1))
    val in   = List(
      ResponseFrame.Header(Chunk.array(h1), hCtx),
      ResponseFrame.Body(b1, IDContext.Absent),
      ResponseFrame.BodyEnd(Chunk.array(e1), eCtx)
    )
    assertEquals(runRewrite(in, RequestID.Num(1), RequestID.Num(1)).toTry.get, in.toVector)
  }

  test("rewriteId streams ID-first responses with Body chunks preserved zero-copy") {
    val h1   = """{"jsonrpc":"2.0","id":1,"result":"""".getBytes("UTF-8")
    val b1   = Chunk.array(("x" * 64).getBytes("UTF-8"))
    val e1   = """"}""".getBytes("UTF-8")
    val hCtx = Fixtures.idContextOf(h1, RequestID.Num(1))
    val eCtx = Fixtures.idContextOf(h1 ++ b1.toArray ++ e1, RequestID.Num(1))
    val in   = List(
      ResponseFrame.Header(Chunk.array(h1), hCtx),
      ResponseFrame.Body(b1, IDContext.Absent),
      ResponseFrame.BodyEnd(Chunk.array(e1), eCtx)
    )
    val out = runRewrite(in, RequestID.Num(1), RequestID.Txt("req-99")).toTry.get
    assertEquals(bytesOf(out), s"""{"jsonrpc":"2.0","id":"req-99","result":"${"x" * 64}"}""")
    assert(out(1).bytes eq b1)
  }

  test("rewriteId splices ID split across 2, 3, and 1-byte frames") {
    // 3 frames (Header + Body + BodyEnd)
    val s0   = """{"jsonrpc":"2.0","result":"ok","i""".getBytes("UTF-8")
    val s1   = """d":12""".getBytes("UTF-8")
    val s2   = """3}""".getBytes("UTF-8")
    val sCtx = Fixtures.idContextOf(s0 ++ s1 ++ s2, RequestID.Num(123))
    val out3 = runRewrite(
      List(
        ResponseFrame.Header(Chunk.array(s0), IDContext.Pending),
        ResponseFrame.Body(Chunk.array(s1), IDContext.Pending),
        ResponseFrame.BodyEnd(Chunk.array(s2), sCtx)
      ),
      RequestID.Num(123),
      RequestID.Num(9999)
    ).toTry.get
    assertEquals(bytesOf(out3), """{"jsonrpc":"2.0","result":"ok","id":9999}""")

    // 1-byte chunks
    val full = """{"jsonrpc":"2.0","result":1,"id":"abc-123"}""".getBytes("UTF-8")
    val bCtx = Fixtures.idContextOf(full, RequestID.Txt("abc-123"))
    val oneB =
      List(ResponseFrame.Header(Chunk.array(full.take(1)), IDContext.Pending)) ++
        full.slice(1, full.length - 1).toList.map(b => ResponseFrame.Body(Chunk.singleton(b), IDContext.Pending)) :+
        ResponseFrame.BodyEnd(Chunk.array(full.takeRight(1)), bCtx)
    val out1B = runRewrite(oneB, RequestID.Txt("abc-123"), RequestID.Num(7)).toTry.get
    assertEquals(bytesOf(out1B), """{"jsonrpc":"2.0","result":1,"id":7}""")
  }

  test("rewriteId handles empty chunks, BodyEnd metadata, and escaped string IDs") {
    val body = """{"jsonrpc":"2.0","id":1,"result":"ok"}""".getBytes("UTF-8")
    val ctx  = Fixtures.idContextOf(body, RequestID.Num(1))
    val meta = Chunk.array(""", "__meta": 1""".getBytes("UTF-8"))

    val frames = List(
      ResponseFrame.Header(Chunk.empty, IDContext.Pending),
      ResponseFrame.Body(Chunk.empty, IDContext.Pending),
      ResponseFrame.Body(Chunk.array(body), IDContext.Pending),
      ResponseFrame.Body(Chunk.empty, IDContext.Pending),
      ResponseFrame.BodyEnd(Chunk.empty, ctx, Some(meta))
    )
    val special = RequestID.Txt("""a"b\c""")
    val out     = runRewrite(frames, RequestID.Num(1), special).toTry.get
    assertEquals(bytesOf(out), """{"jsonrpc":"2.0","id":"a\"b\\c","result":"ok"}""")
    out.last match
      case ResponseFrame.BodyEnd(_, outCtx: IDContext.Found, outMeta) =>
        assertEquals(outCtx.value, special)
        assertEquals(outMeta, Some(meta))
      case other => fail(s"expected BodyEnd, got $other")
  }

  test("rewriteId handles single-frame and multi-frame errors and ErrorBodyEnd with id = None") {
    val errFrame = ResponseFrame.lobsterErrorResponse(RequestID.Num(1), JrpcError(-32000, "err", None))
    val errOut   = runRewrite(List(errFrame), RequestID.Num(1), RequestID.Num(9)).toTry.get
    assert(errOut.head.isError)
    assert(bytesOf(errOut).contains(""""id":9"""))

    val errCtx = ErrorContext(ErrorSource.Node, Some(-32000), Some("boom"))
    val eh     = """{"jsonrpc":"2.0","error":{"code":-32000,""".getBytes("UTF-8")
    val eb     = """"message":"boom"},"i""".getBytes("UTF-8")
    val ee     = """d":1}""".getBytes("UTF-8")
    val idCtx  = Fixtures.idContextOf(eh ++ eb ++ ee, RequestID.Num(1))

    val multiErr = runRewrite(
      List(
        ResponseFrame.ErrorHeader(Chunk.array(eh), errCtx),
        ResponseFrame.ErrorBody(Chunk.array(eb), errCtx),
        ResponseFrame.ErrorBodyEnd(Chunk.array(ee), idCtx, errCtx)
      ),
      RequestID.Num(1),
      RequestID.Txt("err-9")
    ).toTry.get
    assert(multiErr.forall(_.isError))
    assertEquals(bytesOf(multiErr), """{"jsonrpc":"2.0","error":{"code":-32000,"message":"boom"},"id":"err-9"}""")

    val nullIdBytes = """{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse"}}""".getBytes("UTF-8")
    val nullIdEnd   = ResponseFrame.ErrorBodyEnd(Chunk.array(nullIdBytes), IDContext.Absent, errCtx)
    assertEquals(runRewrite(List(nullIdEnd), RequestID.Num(1), RequestID.Num(2)).toTry.get, Vector(nullIdEnd))
  }

  test("rewriteId cannot splice across interrupted or consecutive objects") {
    val id     = RequestID.Num(1)
    val prefix = ResponseFrame.Header(Chunk.array("{".getBytes("UTF-8")), IDContext.Pending)
    val bytes  = """{"jsonrpc":"2.0","id":1,"result":42}""".getBytes("UTF-8")
    val end    = Fixtures.bodyEnd(bytes, id)
    val head   = ResponseFrame.Header(Chunk.empty, IDContext.Pending)
    for
      target <- List(id, RequestID.Num(2))
      frames <- List(List(prefix, head, end), List(end, end))
    do
      assert(runRewrite(frames, id, target).left.exists(_.isInstanceOf[IOException]))
      val split = Stream.emits(frames).covary[Fallible].flatMap(f => Stream.emit(f))
      assert(split.through(TestStream.rewriteId(id, target)).compile.drain.left.exists(_.isInstanceOf[IOException]))
  }

  test("rewriteId rejects invalid bounds, propagates trailing errors, and handles empty/truncated streams") {
    val h1       = """{"jsonrpc":"2.0","id":1,"result":1}""".getBytes("UTF-8")
    val badEnd   = ResponseFrame.BodyEnd(Chunk.array(h1), IDContext(RequestID.Num(1), 0, h1.length + 10))
    val errFrame = ResponseFrame.lobsterErrorResponse(RequestID.Num(1), JrpcError(-32000, "err", None))
    val badErr   = errFrame.copy(id = IDContext(RequestID.Num(1), 0, errFrame.bytes.size + 10))

    assert(runRewrite(List(badEnd), RequestID.Num(1), RequestID.Num(2)).left.exists(_.isInstanceOf[IOException]))
    assert(runRewrite(List(badErr), RequestID.Num(1), RequestID.Num(2)).left.exists(_.isInstanceOf[IOException]))

    // Empty and truncated streams
    assertEquals(runRewrite(Nil, RequestID.Num(1), RequestID.Num(2)), Right(Vector.empty))
    val truncated = List(
      ResponseFrame.Header(Chunk.array("""{"jsonrpc":"2.0","result":1""".getBytes("UTF-8")), IDContext.Pending),
      ResponseFrame.Body(Chunk.array(""","more":2""".getBytes("UTF-8")), IDContext.Pending)
    )
    assert(runRewrite(truncated, RequestID.Num(1), RequestID.Num(2)).left.exists(_.isInstanceOf[IOException]))

    // Trailing stream error after ID-last BodyEnd is propagated
    val s0           = """{"jsonrpc":"2.0","result":"ok","id":1}""".getBytes("UTF-8")
    val sCtx         = Fixtures.idContextOf(s0, RequestID.Num(1))
    val boom         = new IllegalStateException("trailing-boom")
    val withTrailErr = (Stream
      .emits(
        List(ResponseFrame.Header(Chunk.empty, IDContext.Pending), ResponseFrame.BodyEnd(Chunk.array(s0), sCtx))
      )
      .covary[Fallible] ++ Stream.raiseError[Fallible](boom))
      .through(TestStream.rewriteId(RequestID.Num(1), RequestID.Num(7)))
      .compile
      .toVector
    assertEquals(withTrailErr, Left(boom))
  }

  test("rewriteId streams ID-last array result in O(1) before BodyEnd arrives (via streams.decode)") {
    for
      gate <- Deferred[IO, Unit]
      c1        = Chunk.array("""{"jsonrpc":"2.0","result":[1,2""".getBytes("UTF-8"))
      c2        = Chunk.array(",3,4".getBytes("UTF-8"))
      c3        = Chunk.array(",5,6".getBytes("UTF-8"))
      c4        = Chunk.array("""],"id":1}""".getBytes("UTF-8"))
      rawStream = Stream.chunk(c1) ++ Stream.chunk(c2) ++ Stream.chunk(c3) ++ Stream.exec(gate.get) ++ Stream.chunk(c4)
      decoded   = rawStream
        .through(streams.decode)
        .through(TestStream.rewriteId(RequestID.Num(1), RequestID.Txt("f-99")))
      // Pulling the first 3 frames (Header + 2 Body) must complete BEFORE gate is released!
      firstThree <- decoded.take(3).compile.toVector
      _          <- gate.complete(())
      full       <- (Stream.chunk(c1) ++ Stream.chunk(c2) ++ Stream.chunk(c3) ++ Stream.chunk(c4))
        .through(streams.decode)
        .through(TestStream.rewriteId(RequestID.Num(1), RequestID.Txt("f-99")))
        .compile
        .toVector
    yield
      assertEquals(firstThree.size, 3)
      assertEquals(bytesOf(firstThree), """{"jsonrpc":"2.0","result":[1,2,3,4,5,6""")
      assertEquals(bytesOf(full), """{"jsonrpc":"2.0","result":[1,2,3,4,5,6],"id":"f-99"}""")
      full.last match
        case ResponseFrame.BodyEnd(_, ctx: IDContext.Found, _) => assertEquals(ctx.value, RequestID.Txt("f-99"))
        case other                                             => fail(s"expected BodyEnd, got $other")
  }

  test("rewriteId streams ID-last string result in O(1) before BodyEnd arrives (via streams.decode)") {
    for
      gate <- Deferred[IO, Unit]
      c1        = Chunk.array("""{"jsonrpc":"2.0","result":"0xaaaa""".getBytes("UTF-8"))
      c2        = Chunk.array("bbbbbbbb".getBytes("UTF-8"))
      c3        = Chunk.array("""cccc","id":42}""".getBytes("UTF-8"))
      rawStream = Stream.chunk(c1) ++ Stream.chunk(c2) ++ Stream.exec(gate.get) ++ Stream.chunk(c3)
      firstTwo <- rawStream
        .through(streams.decode)
        .through(TestStream.rewriteId(RequestID.Num(42), RequestID.Num(7)))
        .take(2)
        .compile
        .toVector
      _    <- gate.complete(())
      full <- (Stream.chunk(c1) ++ Stream.chunk(c2) ++ Stream.chunk(c3))
        .through(streams.decode)
        .through(TestStream.rewriteId(RequestID.Num(42), RequestID.Num(7)))
        .compile
        .toVector
    yield
      assertEquals(firstTwo.size, 2)
      assertEquals(bytesOf(firstTwo), """{"jsonrpc":"2.0","result":"0xaaaabbbbbbbb""")
      assertEquals(bytesOf(full), """{"jsonrpc":"2.0","result":"0xaaaabbbbbbbbcccc","id":7}""")
  }

  test("rewriteId handles ID-last split across chunks and mid-stream ID with trailing O(1) body (via streams.decode)") {
    val splitIdLast = List(
      """{"jsonrpc":"2.0","result":[1,2""",
      """,3],"i""",
      """d":12""",
      """3}"""
    )
    val midStreamId = List(
      """{"jsonrpc":"2.0","result":[1,2""",
      """,3],"id":12""",
      """3,"extra":[4,5""",
      """,6,7""",
      """]}"""
    )
    val falseAlarmTopLevel = List(
      """{"jsonrpc":"2.0","result":1,""",
      """"extra":[1,2""",
      """,3],"id":1}"""
    )

    def decodeAndRewrite(chunks: List[String], from: RequestID, to: RequestID): IO[Vector[ResponseFrame]] =
      chunks
        .map(s => Stream.chunk(Chunk.array(s.getBytes("UTF-8"))))
        .reduce(_ ++ _)
        .covary[IO]
        .through(streams.decode)
        .through(TestStream.rewriteId(from, to))
        .compile
        .toVector

    for
      outSplit <- decodeAndRewrite(splitIdLast, RequestID.Num(123), RequestID.Txt("split-ok"))
      outMid   <- decodeAndRewrite(midStreamId, RequestID.Num(123), RequestID.Num(999))
      outFalse <- decodeAndRewrite(falseAlarmTopLevel, RequestID.Num(1), RequestID.Num(8))
    yield
      assertEquals(bytesOf(outSplit), """{"jsonrpc":"2.0","result":[1,2,3],"id":"split-ok"}""")
      assertEquals(bytesOf(outMid), """{"jsonrpc":"2.0","result":[1,2,3],"id":999,"extra":[4,5,6,7]}""")
      assertEquals(bytesOf(outFalse), """{"jsonrpc":"2.0","result":1,"extra":[1,2,3],"id":8}""")
      // In midStreamId, the ",6,7" tail chunk must pass through as a separate Body frame (streamTail)
      assert(outMid.exists(f => f.isInstanceOf[ResponseFrame.Body] && new String(f.bytes.toArray, "UTF-8") == ",6,7"))
  }
