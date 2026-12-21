// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package streams

import cats.effect.IO
import fs2.Stream

class ExtractObjectsTest extends munit.CatsEffectSuite {

  private def scan(json: String): IO[List[ResponseFrame]] =
    Stream
      .emits(json.getBytes("UTF-8"))
      .covary[IO]
      .through(decode)
      .compile
      .toList

  private def scanChunked(json: String, chunkSize: Int): IO[List[ResponseFrame]] =
    val bytes = json.getBytes("UTF-8")
    Stream
      .emits(bytes.grouped(chunkSize).map(fs2.Chunk.array).toVector)
      .flatMap(Stream.chunk)
      .covary[IO]
      .through(decode)
      .compile
      .toList

  private def scanToJson(json: String): IO[List[io.circe.Json]] =
    Stream
      .emits(json.getBytes("UTF-8"))
      .covary[IO]
      .through(decode)
      .through(ResponseFrameTestSupport.toJson)
      .compile
      .toList

  private def errored(frames: List[ResponseFrame]): Boolean =
    frames.exists(_.isError)

  private def id(frames: List[ResponseFrame]): Option[RequestID] =
    frames.collectFirst:
      case ResponseFrame.BodyEnd(_, ctx: IDContext.Found, _)      => ctx.value
      case ResponseFrame.ErrorBodyEnd(_, ctx: IDContext.Found, _) => ctx.value

  test("single error response with numeric ID") {
    scan("""{"id":1,"error":{"code":-32603,"message":"Internal error"},"jsonrpc":"2.0"}""").map { frames =>
      assert(errored(frames))
      assertEquals(id(frames), Some(RequestID.Num(1)))
    }
  }

  test("single success response with numeric ID") {
    scan("""{"id":1,"result":{"value":42},"jsonrpc":"2.0"}""").map { frames =>
      assert(!errored(frames))
      assertEquals(id(frames), Some(RequestID.Num(1)))
    }
  }

  test("single success response with string ID") {
    scan("""{"id":"test-123","result":"success","jsonrpc":"2.0"}""").map { frames =>
      assert(!errored(frames))
      assertEquals(id(frames), Some(RequestID.Txt("test-123")))
    }
  }

  test("single error response with string ID") {
    scan("""{"id":"error-456","error":{"code":-1,"message":"failed"},"jsonrpc":"2.0"}""").map { frames =>
      assert(errored(frames))
      assertEquals(id(frames), Some(RequestID.Txt("error-456")))
    }
  }

  test("response with null result is errored") {
    scan("""{"id":1,"result":null,"jsonrpc":"2.0"}""").map { frames =>
      assert(errored(frames))
      assertEquals(id(frames), Some(RequestID.Num(1)))
    }
  }

  test("response with null error and valid result is success") {
    scan("""{"id":1,"error":null,"result":"ok","jsonrpc":"2.0"}""").map { frames =>
      assert(!errored(frames))
      assertEquals(id(frames), Some(RequestID.Num(1)))
    }
  }

  test("response with nested objects in result") {
    scan("""{"id":1,"result":{"nested":{"deep":{"value":123}}},"jsonrpc":"2.0"}""").map { frames =>
      assert(!errored(frames))
      assertEquals(id(frames), Some(RequestID.Num(1)))
    }
  }

  test("response with nested objects in error") {
    scan("""{"id":1,"error":{"code":-32603,"data":{"details":{"reason":"timeout"}}},"jsonrpc":"2.0"}""").map { frames =>
      assert(errored(frames))
      assertEquals(id(frames), Some(RequestID.Num(1)))
    }
  }

  test("response with arrays in result") {
    scan("""{"id":1,"result":[{"item":1},{"item":2}],"jsonrpc":"2.0"}""").map { frames =>
      assert(!errored(frames))
      assertEquals(id(frames), Some(RequestID.Num(1)))
    }
  }

  test("multiple responses with mixed ID types") {
    scan("""{"id":1,"result":"first","jsonrpc":"2.0"}{"id":"second","error":{"code":-1},"jsonrpc":"2.0"}""").map {
      frames =>
        val ends = frames.collect:
          case ResponseFrame.BodyEnd(_, i: IDContext.Found, _)      => (i.value, false)
          case ResponseFrame.ErrorBodyEnd(_, i: IDContext.Found, _) => (i.value, true)
        assertEquals(ends.length, 2)
        assertEquals(ends(0), (RequestID.Num(1), false))
        assertEquals(ends(1), (RequestID.Txt("second"), true))
    }
  }

  test("response without jsonrpc field") {
    scan("""{"id":1,"result":"success"}""").map { frames =>
      assert(!errored(frames))
      assertEquals(id(frames), Some(RequestID.Num(1)))
    }
  }

  test("empty stream returns empty list") {
    scan("").map { frames =>
      assertEquals(frames.length, 0)
    }
  }

  test("missing ID field with non-null result is forwarded (id not required for success)") {
    scan("""{"result":"success","jsonrpc":"2.0"}""").map { frames =>
      assert(!errored(frames))
      assertEquals(id(frames), None)
    }
  }

  test("missing result and error fields emits errored response") {
    scan("""{"id":1,"jsonrpc":"2.0"}""").map { frames =>
      assert(errored(frames))
      assertEquals(id(frames), Some(RequestID.Num(1)))
    }
  }

  test("response split across multiple chunks") {
    scanChunked("""{"id":1,"result":{"large":"data with spaces and content"},"jsonrpc":"2.0"}""", 4).map { frames =>
      assert(!errored(frames))
      assertEquals(id(frames), Some(RequestID.Num(1)))
    }
  }

  test("two responses packed in a single chunk (Shape.Multiple regression)") {
    scanToJson("""{"id":1,"result":"first","jsonrpc":"2.0"}{"id":2,"result":"second","jsonrpc":"2.0"}""").map { jsons =>
      assertEquals(jsons.length, 2)
      assertEquals(jsons(0).hcursor.get[Int]("id"), Right(1))
      assertEquals(jsons(1).hcursor.get[Int]("id"), Right(2))
    }
  }

  test("three responses packed in a single chunk (Shape.Multiple regression)") {
    scanToJson(
      """{"id":1,"result":"first","jsonrpc":"2.0"}{"id":2,"error":{"code":-1,"message":"oops"},"jsonrpc":"2.0"}{"id":3,"result":{"nested":{"v":42}},"jsonrpc":"2.0"}"""
    ).map { jsons =>
      assertEquals(jsons.length, 3)
      assertEquals(jsons(0).hcursor.get[Int]("id"), Right(1))
      assertEquals(jsons(0).hcursor.downField("result").focus.isDefined, true)
      assertEquals(jsons(1).hcursor.get[Int]("id"), Right(2))
      assertEquals(jsons(1).hcursor.downField("error").focus.isDefined, true)
      assertEquals(jsons(2).hcursor.get[Int]("id"), Right(3))
      assertEquals(jsons(2).hcursor.downField("result").focus.isDefined, true)
    }
  }

  test("batch array is transparently unwrapped") {
    scanToJson("""[{"id":1,"result":"a","jsonrpc":"2.0"},{"id":2,"result":"b","jsonrpc":"2.0"}]""").map { jsons =>
      assertEquals(jsons.length, 2)
      assertEquals(jsons(0).hcursor.get[Int]("id"), Right(1))
      assertEquals(jsons(1).hcursor.get[Int]("id"), Right(2))
    }
  }

  test("forwarded response round-trips through encode (Single shape)") {
    scanToJson("""{"id":1,"result":{"value":42},"jsonrpc":"2.0"}""").map { jsons =>
      assertEquals(jsons.length, 1)
      assertEquals(jsons.head.hcursor.get[Int]("id"), Right(1))
      assertEquals(jsons.head.hcursor.downField("result").get[Int]("value"), Right(42))
    }
  }

  // Regression: encode(Shape.Multiple) used to append a `,` to every BodyEnd, producing a trailing
  // comma before `]` and breaking downstream JSON parsing (e.g. IntegrationTest batch responses).
  private def encodeToString(frames: List[ResponseFrame], shape: Shape): IO[String] =
    Stream
      .emits(frames)
      .covary[IO]
      .through(encode(shape))
      .compile
      .toList
      .map(_.flatMap(_.toArray.toSeq).toArray)
      .map(new String(_, "UTF-8"))

  test("encode(Multiple) wraps objects in a valid JSON array (no trailing comma)") {
    val src =
      s"""[${"{\"id\":1,\"result\":\"a\",\"jsonrpc\":\"2.0\"}"},${"{\"id\":2,\"result\":\"b\",\"jsonrpc\":\"2.0\"}"}]"""
    val parser = io.circe.parser.parse(_: String)
    for
      frames <- scan(src)
      out    <- encodeToString(frames, Shape.Multiple)
    yield
      assert(parser(out).isRight, s"encode produced invalid JSON: $out")
      assert(!out.contains(",]"), s"trailing comma in: $out")
  }

  test("encode(Multiple) separates Error frames from neighbours") {
    val errBytes = """{"id":1,"error":{"code":-1,"message":"x"},"jsonrpc":"2.0"}""".getBytes("UTF-8")
    val okBytes  = """{"id":2,"result":"a","jsonrpc":"2.0"}""".getBytes("UTF-8")
    val frames   = List[ResponseFrame](
      ResponseFrame
        .ErrorBodyEnd(fs2.Chunk.array(errBytes), IDContext(RequestID.Num(1), 0, 0), ErrorContext(ErrorSource.Node)),
      ResponseFrame.Header(fs2.Chunk.empty, IDContext.Pending),
      ResponseFrame.BodyEnd(fs2.Chunk.array(okBytes), IDContext.Absent)
    )
    for out <- encodeToString(frames, Shape.Multiple)
    yield
      assert(io.circe.parser.parse(out).isRight, s"encode produced invalid JSON: $out")
      assertEquals(io.circe.parser.parse(out).toOption.flatMap(_.asArray.map(_.size)), Some(2))
  }

  // --- metadata injection (wireBytes / encode) ---

  private val originMeta: fs2.Chunk[Byte] =
    fs2.Chunk.array(""", "__metadata": {"__lobster_origin": "test-remote"}""".getBytes("UTF-8"))

  test("encode(Single) injects metadata field before closing brace") {
    val raw   = """{"jsonrpc":"2.0","id":1,"result":42}""".getBytes("UTF-8")
    val frame = ResponseFrame.BodyEnd(fs2.Chunk.array(raw), IDContext.Absent, Some(originMeta))
    for out <- encodeToString(List(frame), Shape.Single)
    yield
      val json = io.circe.parser.parse(out).fold(e => fail(e.toString), identity)
      assertEquals(json.hcursor.get[Int]("result"), Right(42))
      assertEquals(
        json.hcursor.downField("__metadata").get[String]("__lobster_origin"),
        Right("test-remote")
      )
  }

  test("encode(Single) passes BodyEnd without metadata through unchanged") {
    val raw   = """{"jsonrpc":"2.0","id":1,"result":42}""".getBytes("UTF-8")
    val frame = ResponseFrame.BodyEnd(fs2.Chunk.array(raw), IDContext.Absent)
    for out <- encodeToString(List(frame), Shape.Single)
    yield
      val json = io.circe.parser.parse(out).fold(e => fail(e.toString), identity)
      assertEquals(json.hcursor.get[Int]("result"), Right(42))
      assert(json.hcursor.downField("__metadata").focus.isEmpty, s"unexpected __metadata in: $out")
  }

  test("encode(Multiple) injects metadata in every BodyEnd frame of an array") {
    val raw1   = """{"jsonrpc":"2.0","id":1,"result":"a"}""".getBytes("UTF-8")
    val raw2   = """{"jsonrpc":"2.0","id":2,"result":"b"}""".getBytes("UTF-8")
    val frames = List[ResponseFrame](
      ResponseFrame.BodyEnd(fs2.Chunk.array(raw1), IDContext.Absent, Some(originMeta)),
      ResponseFrame.BodyEnd(fs2.Chunk.array(raw2), IDContext.Absent, Some(originMeta))
    )
    for out <- encodeToString(frames, Shape.Multiple)
    yield
      val arr   = io.circe.parser.parse(out).fold(e => fail(e.toString), identity)
      val elems = arr.asArray.getOrElse(fail(s"expected JSON array, got: $out"))
      assertEquals(elems.size, 2)
      elems.foreach { json =>
        assertEquals(
          json.hcursor.downField("__metadata").get[String]("__lobster_origin"),
          Right("test-remote")
        )
      }
  }

  test("encode(Multiple) mixes frames with and without metadata correctly") {
    val withMeta    = """{"jsonrpc":"2.0","id":1,"result":"ok"}""".getBytes("UTF-8")
    val withoutMeta = """{"jsonrpc":"2.0","id":2,"result":"ok"}""".getBytes("UTF-8")
    val frames      = List[ResponseFrame](
      ResponseFrame.BodyEnd(fs2.Chunk.array(withMeta), IDContext.Absent, Some(originMeta)),
      ResponseFrame.BodyEnd(fs2.Chunk.array(withoutMeta), IDContext.Absent)
    )
    for out <- encodeToString(frames, Shape.Multiple)
    yield
      val arr   = io.circe.parser.parse(out).fold(e => fail(e.toString), identity)
      val elems = arr.asArray.getOrElse(fail(s"expected JSON array, got: $out"))
      assertEquals(elems.size, 2)
      assert(elems(0).hcursor.downField("__metadata").focus.isDefined, "first element missing __metadata")
      assert(elems(1).hcursor.downField("__metadata").focus.isEmpty, "second element should have no __metadata")
  }

  test("BodyEnd.bytes is unaffected by metadata (raw chunk unchanged for cache)") {
    val raw   = """{"jsonrpc":"2.0","id":1,"result":42}""".getBytes("UTF-8")
    val frame = ResponseFrame.BodyEnd(fs2.Chunk.array(raw), IDContext.Absent, Some(originMeta))
    assertEquals(frame.bytes.toArray.toSeq, raw.toSeq)
  }

  test("non-JSON upstream body raises error containing the body prefix") {
    scan("rate limited").attempt.map {
      case Left(e) =>
        val msg = Option(e.getMessage).getOrElse("")
        assert(
          msg.contains("rate limited"),
          s"expected error message to include the upstream body prefix, got: $msg"
        )
      case Right(frames) =>
        fail(s"expected scan to fail on non-JSON body, got frames: $frames")
    }
  }
}
