// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.pipeline.backend

import cats.data.Chain
import fs2.Chunk
import lobster.RequestID

class ResponseMetaCodecTest extends munit.FunSuite:

  private def arraySlice(json: String): Chunk[Byte] =
    Chunk.array(json.getBytes(java.nio.charset.StandardCharsets.UTF_8))

  private def singleChain(json: String): Chain[Chunk[Byte]] =
    Chain.one(arraySlice(json))

  // Splits json into multiple Chunk.ArraySlice of at most `size` bytes.
  // Forces the multi-chunk path (ChainChunkInputStream) in toLazyResponse.
  private def multiChain(json: String, size: Int): Chain[Chunk[Byte]] =
    val bytes = json.getBytes(java.nio.charset.StandardCharsets.UTF_8)
    Chain.fromSeq(bytes.grouped(size).map(Chunk.array).toSeq)

  // ── Single ArraySlice chunk (production path) ──────────────────────

  test("single chunk – numeric id, success") {
    val raw = singleChain("""{"id":1,"result":"ok","jsonrpc":"2.0"}""")
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.id, RequestID.Num(1))
    assertEquals(lr.errored, false)
  }

  test("single chunk – string id, success") {
    val raw = singleChain("""{"id":"abc-123","result":"ok","jsonrpc":"2.0"}""")
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.id, RequestID.Txt("abc-123"))
    assertEquals(lr.errored, false)
  }

  test("single chunk – numeric id, non-null error") {
    val raw = singleChain("""{"id":42,"error":{"code":-32603,"message":"Internal error"},"jsonrpc":"2.0"}""")
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.id, RequestID.Num(42))
    assertEquals(lr.errored, true)
  }

  test("single chunk – string id, non-null error") {
    val raw = singleChain("""{"id":"req-999","error":{"code":-1,"message":"fail"},"jsonrpc":"2.0"}""")
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.id, RequestID.Txt("req-999"))
    assertEquals(lr.errored, true)
  }

  test("single chunk – null result is errored") {
    val raw = singleChain("""{"id":1,"result":null,"jsonrpc":"2.0"}""")
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.errored, true)
  }

  test("single chunk – null error + non-null result is success") {
    val raw = singleChain("""{"id":1,"error":null,"result":"ok","jsonrpc":"2.0"}""")
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.errored, false)
  }

  test("single chunk – non-null error takes priority over non-null result") {
    val raw = singleChain("""{"id":1,"error":{"code":-1},"result":"ok","jsonrpc":"2.0"}""")
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.errored, true)
  }

  test("single chunk – id appears last (field order independence)") {
    val raw = singleChain("""{"jsonrpc":"2.0","result":"ok","id":7}""")
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.id, RequestID.Num(7))
    assertEquals(lr.errored, false)
  }

  test("single chunk – error appears before id") {
    val raw = singleChain("""{"error":{"code":-1},"id":3,"jsonrpc":"2.0"}""")
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.id, RequestID.Num(3))
    assertEquals(lr.errored, true)
  }

  test("single chunk – deep nested result is fully skipped without error") {
    val raw = singleChain("""{"id":1,"result":{"a":{"b":{"c":[1,{"x":2},3]}}},"jsonrpc":"2.0"}""")
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.id, RequestID.Num(1))
    assertEquals(lr.errored, false)
  }

  test("single chunk – result with braces in string value is skipped correctly") {
    val raw = singleChain("""{"id":1,"result":"{\"nested\":\"value\"}","jsonrpc":"2.0"}""")
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.id, RequestID.Num(1))
    assertEquals(lr.errored, false)
  }

  test("single chunk – raw Chain preserved unchanged") {
    val raw = singleChain("""{"id":1,"result":"ok"}""")
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.raw, raw)
  }

  // ── Multi-chunk path (ChainChunkInputStream) ──────────────────────

  test("multi-chunk – numeric id, success") {
    val raw = multiChain("""{"id":5,"result":{"value":42},"jsonrpc":"2.0"}""", size = 4)
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.id, RequestID.Num(5))
    assertEquals(lr.errored, false)
  }

  test("multi-chunk – string id, non-null error") {
    val raw = multiChain("""{"id":"multi-err","error":{"code":-32600},"jsonrpc":"2.0"}""", size = 4)
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.id, RequestID.Txt("multi-err"))
    assertEquals(lr.errored, true)
  }

  test("multi-chunk – null result is errored") {
    val raw = multiChain("""{"id":1,"result":null,"jsonrpc":"2.0"}""", size = 3)
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.errored, true)
  }

  test("multi-chunk – null error + non-null result is success") {
    val raw = multiChain("""{"id":2,"error":null,"result":"ok","jsonrpc":"2.0"}""", size = 5)
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.errored, false)
  }

  test("multi-chunk – raw Chain preserved unchanged") {
    val raw = multiChain("""{"id":1,"result":"ok"}""", size = 4)
    val lr  = ResponseMetaCodec.toLazyResponse(raw)
    assertEquals(lr.raw, raw)
  }

  // ── Edge cases ────────────────────────────────────────────────────

  test("empty chain throws IllegalStateException") {
    intercept[IllegalStateException]:
      ResponseMetaCodec.toLazyResponse(Chain.empty)
  }
