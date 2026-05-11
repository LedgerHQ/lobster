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
    frames.exists(_.isInstanceOf[ResponseFrame.Error])

  private def id(frames: List[ResponseFrame]): Option[RequestID] =
    frames.collectFirst:
      case ResponseFrame.BodyEnd(_, Some(ctx)) => ctx.value
      case ResponseFrame.Error(id, _, _)       => id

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
          case e: ResponseFrame.Error      => (e.id, true)
          case ResponseFrame.BodyEnd(_, i) => (i.get.value, false)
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
