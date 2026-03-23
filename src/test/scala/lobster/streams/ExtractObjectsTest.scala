// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package streams

import cats.effect.IO
import fs2.Stream

class ExtractObjectsTest extends munit.CatsEffectSuite {

  private def scan(json: String): IO[List[LazyResponse]] =
    Stream
      .emits(json.getBytes("UTF-8"))
      .covary[IO]
      .through(LazyResponse.scan)
      .compile
      .toList

  private def scanChunked(json: String, chunkSize: Int): IO[List[LazyResponse]] =
    val bytes = json.getBytes("UTF-8")
    Stream
      .emits(bytes.grouped(chunkSize).map(fs2.Chunk.array).toVector)
      .flatMap(Stream.chunk)
      .covary[IO]
      .through(LazyResponse.scan)
      .compile
      .toList

  test("single error response with numeric ID") {
    scan("""{"id":1,"error":{"code":-32603,"message":"Internal error"},"jsonrpc":"2.0"}""").map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, true)
      assertEquals(responses.head.id, RequestID.Num(1))
    }
  }

  test("single success response with numeric ID") {
    scan("""{"id":1,"result":{"value":42},"jsonrpc":"2.0"}""").map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, false)
      assertEquals(responses.head.id, RequestID.Num(1))
    }
  }

  test("single success response with string ID") {
    scan("""{"id":"test-123","result":"success","jsonrpc":"2.0"}""").map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, false)
      assertEquals(responses.head.id, RequestID.Txt("test-123"))
    }
  }

  test("single error response with string ID") {
    scan("""{"id":"error-456","error":{"code":-1,"message":"failed"},"jsonrpc":"2.0"}""").map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, true)
      assertEquals(responses.head.id, RequestID.Txt("error-456"))
    }
  }

  test("response with null result is errored") {
    scan("""{"id":1,"result":null,"jsonrpc":"2.0"}""").map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, true)
      assertEquals(responses.head.id, RequestID.Num(1))
    }
  }

  test("response with null error and valid result is success") {
    scan("""{"id":1,"error":null,"result":"ok","jsonrpc":"2.0"}""").map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, false)
      assertEquals(responses.head.id, RequestID.Num(1))
    }
  }

  test("response with nested objects in result") {
    scan("""{"id":1,"result":{"nested":{"deep":{"value":123}}},"jsonrpc":"2.0"}""").map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, false)
      assertEquals(responses.head.id, RequestID.Num(1))
    }
  }

  test("response with nested objects in error") {
    scan("""{"id":1,"error":{"code":-32603,"data":{"details":{"reason":"timeout"}}},"jsonrpc":"2.0"}""").map {
      responses =>
        assertEquals(responses.length, 1)
        assertEquals(responses.head.errored, true)
        assertEquals(responses.head.id, RequestID.Num(1))
    }
  }

  test("response with arrays in result") {
    scan("""{"id":1,"result":[{"item":1},{"item":2}],"jsonrpc":"2.0"}""").map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, false)
      assertEquals(responses.head.id, RequestID.Num(1))
    }
  }

  test("multiple responses with mixed ID types") {
    scan("""{"id":1,"result":"first","jsonrpc":"2.0"}{"id":"second","error":{"code":-1},"jsonrpc":"2.0"}""").map {
      responses =>
        assertEquals(responses.length, 2)
        assertEquals(responses(0).errored, false)
        assertEquals(responses(0).id, RequestID.Num(1))
        assertEquals(responses(1).errored, true)
        assertEquals(responses(1).id, RequestID.Txt("second"))
    }
  }

  test("response without jsonrpc field") {
    scan("""{"id":1,"result":"success"}""").map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, false)
      assertEquals(responses.head.id, RequestID.Num(1))
    }
  }

  test("empty stream returns empty list") {
    scan("").map { responses =>
      assertEquals(responses.length, 0)
    }
  }

  test("missing ID field emits errored response with default id") {
    scan("""{"result":"success","jsonrpc":"2.0"}""").map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, true)
      assertEquals(responses.head.id, RequestID.Num(0))
    }
  }

  test("missing result and error fields emits errored response") {
    scan("""{"id":1,"jsonrpc":"2.0"}""").map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, true)
      assertEquals(responses.head.id, RequestID.Num(1))
    }
  }

  test("response with both error and result fields — error wins") {
    scan("""{"id":1,"result":"success","error":{"code":-1},"jsonrpc":"2.0"}""").map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, true)
      assertEquals(responses.head.id, RequestID.Num(1))
    }
  }

  test("response split across multiple chunks") {
    scanChunked("""{"id":1,"result":{"large":"data with spaces and content"},"jsonrpc":"2.0"}""", 4).map { responses =>
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, false)
      assertEquals(responses.head.id, RequestID.Num(1))
    }
  }

  test("two responses packed in a single chunk (Shape.Multiple regression)") {
    scan("""{"id":1,"result":"first","jsonrpc":"2.0"}{"id":2,"result":"second","jsonrpc":"2.0"}""").map { responses =>
      assertEquals(responses.length, 2)
      assertEquals(responses(0).id, RequestID.Num(1))
      assertEquals(responses(1).id, RequestID.Num(2))
    }
  }

  test("three responses packed in a single chunk (Shape.Multiple regression)") {
    scan(
      """{"id":1,"result":"first","jsonrpc":"2.0"}{"id":2,"error":{"code":-1,"message":"oops"},"jsonrpc":"2.0"}{"id":3,"result":{"nested":{"v":42}},"jsonrpc":"2.0"}"""
    ).map { responses =>
      assertEquals(responses.length, 3)
      assertEquals(responses(0).id, RequestID.Num(1))
      assertEquals(responses(0).errored, false)
      assertEquals(responses(1).id, RequestID.Num(2))
      assertEquals(responses(1).errored, true)
      assertEquals(responses(2).id, RequestID.Num(3))
      assertEquals(responses(2).errored, false)
    }
  }

  test("batch array is transparently unwrapped") {
    scan("""[{"id":1,"result":"a","jsonrpc":"2.0"},{"id":2,"result":"b","jsonrpc":"2.0"}]""").map { responses =>
      assertEquals(responses.length, 2)
      assertEquals(responses(0).id, RequestID.Num(1))
      assertEquals(responses(1).id, RequestID.Num(2))
    }
  }
}
