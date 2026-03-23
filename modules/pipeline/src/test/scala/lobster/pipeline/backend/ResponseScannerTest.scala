// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.pipeline.backend

import cats.effect.IO
import fs2.Chunk
import fs2.Stream
import lobster.RequestID
import munit.CatsEffectSuite

class ResponseScannerTest extends CatsEffectSuite:

  private def scan(json: String): IO[List[LazyResponse]] =
    Stream
      .emits(json.getBytes(java.nio.charset.StandardCharsets.UTF_8))
      .covary[IO]
      .through(ResponseScanner.scan)
      .compile
      .toList

  // Sends the json as many small chunks, forcing the splitter to accumulate
  // across multiple Chunk[Byte] and the codec to use ChainChunkInputStream.
  private def scanChunked(json: String, size: Int): IO[List[LazyResponse]] =
    val bytes = json.getBytes(java.nio.charset.StandardCharsets.UTF_8)
    Stream
      .emits(bytes.grouped(size).map(Chunk.array).toSeq)
      .flatMap(Stream.chunk)
      .covary[IO]
      .through(ResponseScanner.scan)
      .compile
      .toList

  // ── Single response ───────────────────────────────────────────────

  test("single response – numeric id, success") {
    for responses <- scan("""{"id":1,"result":"ok","jsonrpc":"2.0"}""")
    yield
      assertEquals(responses.length, 1)
      assertEquals(responses.head.id, RequestID.Num(1))
      assertEquals(responses.head.errored, false)
  }

  test("single response – string id, success") {
    for responses <- scan("""{"id":"abc","result":42,"jsonrpc":"2.0"}""")
    yield
      assertEquals(responses.length, 1)
      assertEquals(responses.head.id, RequestID.Txt("abc"))
      assertEquals(responses.head.errored, false)
  }

  test("single response – numeric id, non-null error") {
    for responses <- scan("""{"id":2,"error":{"code":-32603,"message":"Internal error"},"jsonrpc":"2.0"}""")
    yield
      assertEquals(responses.length, 1)
      assertEquals(responses.head.id, RequestID.Num(2))
      assertEquals(responses.head.errored, true)
  }

  test("single response – null result is errored") {
    for responses <- scan("""{"id":1,"result":null,"jsonrpc":"2.0"}""")
    yield
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, true)
  }

  test("single response – null error + non-null result is success") {
    for responses <- scan("""{"id":1,"error":null,"result":"ok","jsonrpc":"2.0"}""")
    yield
      assertEquals(responses.length, 1)
      assertEquals(responses.head.errored, false)
  }

  // ── Depth tracking (braces/quotes in values must not split) ──────

  test("braces inside string value do not split the object") {
    for responses <- scan("""{"id":1,"result":"{not a real brace}","jsonrpc":"2.0"}""")
    yield
      assertEquals(responses.length, 1)
      assertEquals(responses.head.id, RequestID.Num(1))
      assertEquals(responses.head.errored, false)
  }

  test("deeply nested result does not confuse depth counter") {
    for responses <- scan("""{"id":1,"result":{"a":{"b":{"c":{"d":1}}}},"jsonrpc":"2.0"}""")
    yield
      assertEquals(responses.length, 1)
      assertEquals(responses.head.id, RequestID.Num(1))
  }

  // ── Multiple responses in stream ──────────────────────────────────

  test("two responses concatenated in stream") {
    for
      responses <- scan(
        """{"id":1,"result":"first","jsonrpc":"2.0"}""" +
          """{"id":2,"result":"second","jsonrpc":"2.0"}"""
      )
    yield
      assertEquals(responses.length, 2)
      assertEquals(responses(0).id, RequestID.Num(1))
      assertEquals(responses(0).errored, false)
      assertEquals(responses(1).id, RequestID.Num(2))
      assertEquals(responses(1).errored, false)
  }

  test("two responses, one success one error") {
    for
      responses <- scan(
        """{"id":1,"result":"ok","jsonrpc":"2.0"}""" +
          """{"id":2,"error":{"code":-1},"jsonrpc":"2.0"}"""
      )
    yield
      assertEquals(responses.length, 2)
      assertEquals(responses(0).errored, false)
      assertEquals(responses(1).errored, true)
  }

  // ── Chunked delivery (forces multi-chunk accumulation) ───────────

  test("single response split across 3-byte chunks") {
    for responses <- scanChunked("""{"id":42,"result":"hello","jsonrpc":"2.0"}""", size = 3)
    yield
      assertEquals(responses.length, 1)
      assertEquals(responses.head.id, RequestID.Num(42))
      assertEquals(responses.head.errored, false)
  }

  test("error response split across 4-byte chunks") {
    for responses <- scanChunked("""{"id":7,"error":{"code":-32600},"jsonrpc":"2.0"}""", size = 4)
    yield
      assertEquals(responses.length, 1)
      assertEquals(responses.head.id, RequestID.Num(7))
      assertEquals(responses.head.errored, true)
  }

  test("two responses split across small chunks") {
    for
      responses <- scanChunked(
        """{"id":1,"result":"first","jsonrpc":"2.0"}""" +
          """{"id":2,"result":"second","jsonrpc":"2.0"}""",
        size = 5
      )
    yield
      assertEquals(responses.length, 2)
      assertEquals(responses(0).id, RequestID.Num(1))
      assertEquals(responses(1).id, RequestID.Num(2))
  }

  // ── Empty stream ──────────────────────────────────────────────────

  test("empty stream produces no responses") {
    for responses <- scan("")
    yield assertEquals(responses.length, 0)
  }
