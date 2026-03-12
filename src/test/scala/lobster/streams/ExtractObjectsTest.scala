// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package streams

import fs2.Chunk
import fs2.Fallible
import fs2.Stream
import fs2.data.json.Token

class ExtractObjectsTest extends munit.FunSuite {

  def chunk(json: String): Chunk[Token] =
    val stream = fs2.Stream.emit(json).covary[fs2.Fallible].through(fs2.data.json.tokens)
    stream.chunks.compile.onlyOrError match
      case Left(error)  => fail(s"Failed to convert JSON to tokens: $error")
      case Right(value) => value

  case class CompiledResponse(errored: Boolean, id: RequestID, tokens: List[Chunk[Token]])

  object CompiledResponse:
    def fromLazyResponse(lzy: LazyResponse[Fallible]): Either[Throwable, CompiledResponse] =
      lzy.tokens.chunks.compile.toList.map { tokens =>
        CompiledResponse(lzy.errored, lzy.id, tokens)
      }

  def extract(chunks: List[Chunk[Token]]): Either[Throwable, List[CompiledResponse]] =
    Stream
      .emits(chunks)
      .flatMap(Stream.chunk)
      .through(extractObjects[Fallible])
      .map(CompiledResponse.fromLazyResponse)
      .rethrow
      .compile
      .toList

  test("single error response with numeric ID") {
    val input = List(
      chunk("""{"id":1,"error":{"code":-32603,"message":"Internal error"},"jsonrpc":"2.0"}""")
    )

    val expected = List(
      CompiledResponse(true, RequestID.Num(1), input)
    )

    assertEquals(extract(input), Right(expected))
  }

  test("single success response with numeric ID") {
    val input = List(
      chunk("""{"id":1,"result":{"value":42},"jsonrpc":"2.0"}""")
    )

    val expected = List(
      CompiledResponse(false, RequestID.Num(1), input)
    )

    assertEquals(extract(input), Right(expected))
  }

  test("single success response with string ID") {
    val input = List(
      chunk("""{"id":"test-123","result":"success","jsonrpc":"2.0"}""")
    )

    val expected = List(
      CompiledResponse(false, RequestID.Txt("test-123"), input)
    )

    assertEquals(extract(input), Right(expected))
  }

  test("single error response with string ID") {
    val input = List(
      chunk("""{"id":"error-456","error":{"code":-1,"message":"failed"},"jsonrpc":"2.0"}""")
    )

    val expected = List(
      CompiledResponse(true, RequestID.Txt("error-456"), input)
    )

    assertEquals(extract(input), Right(expected))
  }

  test("response with null result is errored") {
    val input = List(
      chunk("""{"id":1,"result":null,"jsonrpc":"2.0"}""")
    )

    val expected = List(
      CompiledResponse(true, RequestID.Num(1), input)
    )

    assertEquals(extract(input), Right(expected))
  }

  test("response with null error and valid result is success") {
    val input = List(
      chunk("""{"id":1,"error":null,"result":"ok","jsonrpc":"2.0"}""")
    )

    val expected = List(
      CompiledResponse(false, RequestID.Num(1), input)
    )

    assertEquals(extract(input), Right(expected))
  }

  test("response with nested objects in result") {
    val input = List(
      chunk("""{"id":1,"result":{"nested":{"deep":{"value":123}}},"jsonrpc":"2.0"}""")
    )

    val expected = List(
      CompiledResponse(false, RequestID.Num(1), input)
    )

    assertEquals(extract(input), Right(expected))
  }

  test("response with nested objects in error") {
    val input = List(
      chunk("""{"id":1,"error":{"code":-32603,"data":{"details":{"reason":"timeout"}}},"jsonrpc":"2.0"}""")
    )

    val expected = List(
      CompiledResponse(true, RequestID.Num(1), input)
    )

    assertEquals(extract(input), Right(expected))
  }

  test("response with arrays in result") {
    val input = List(
      chunk("""{"id":1,"result":[{"item":1},{"item":2}],"jsonrpc":"2.0"}""")
    )

    val expected = List(
      CompiledResponse(false, RequestID.Num(1), input)
    )

    assertEquals(extract(input), Right(expected))
  }

  test("multiple responses with mixed ID types") {
    val chunk1 = chunk("""{"id":1,"result":"first","jsonrpc":"2.0"}""")
    val chunk2 = chunk("""{"id":"second","error":{"code":-1},"jsonrpc":"2.0"}""")
    val input  = List(chunk1, chunk2)

    val expected = List(
      CompiledResponse(false, RequestID.Num(1), List(chunk1)),
      CompiledResponse(true, RequestID.Txt("second"), List(chunk2))
    )

    assertEquals(extract(input), Right(expected))
  }

  test("response without jsonrpc field") {
    val input = List(
      chunk("""{"id":1,"result":"success"}""")
    )

    val expected = List(
      CompiledResponse(false, RequestID.Num(1), input)
    )

    assertEquals(extract(input), Right(expected))
  }

  test("empty stream returns empty list") {
    val input    = List.empty[Chunk[Token]]
    val expected = List.empty[CompiledResponse]

    assertEquals(extract(input), Right(expected))
  }

  test("missing ID field raises error") {
    val input = List(
      chunk("""{"result":"success","jsonrpc":"2.0"}""")
    )

    assert(extract(input).isLeft)
  }

  test("missing result and error fields raises error") {
    val input = List(
      chunk("""{"id":1,"jsonrpc":"2.0"}""")
    )

    assert(extract(input).isLeft)
  }

  test("response with both error and result fields") {
    val input = List(
      chunk("""{"id":1,"result":"success","error":{"code":-1},"jsonrpc":"2.0"}""")
    )

    // This should be treated as errored since error is non-null
    val expected = List(
      CompiledResponse(true, RequestID.Num(1), input)
    )

    assertEquals(extract(input), Right(expected))
  }

  test("response split across multiple chunks") {
    // Create a response that will be split when tokenized
    val json      = """{"id":1,"result":{"large":"data with spaces and content"},"jsonrpc":"2.0"}"""
    val allTokens = chunk(json)

    // Split the tokens across chunks
    val mid    = allTokens.size / 2
    val chunk1 = allTokens.take(mid)
    val chunk2 = allTokens.drop(mid)
    val input  = List(chunk1, chunk2)

    val expected = List(
      CompiledResponse(false, RequestID.Num(1), List(chunk1, chunk2))
    )

    assertEquals(extract(input), Right(expected))
  }

  test("two responses packed in a single chunk (Shape.Multiple regression)") {
    val resp1    = chunk("""{"id":1,"result":"first","jsonrpc":"2.0"}""")
    val resp2    = chunk("""{"id":2,"result":"second","jsonrpc":"2.0"}""")
    val combined = Chunk.concat(List(resp1, resp2))
    val input    = List(combined)

    val expected = List(
      CompiledResponse(false, RequestID.Num(1), List(combined.take(resp1.size))),
      CompiledResponse(false, RequestID.Num(2), List(combined.drop(resp1.size)))
    )

    assertEquals(extract(input), Right(expected))
  }

  test("three responses packed in a single chunk (Shape.Multiple regression)") {
    val resp1    = chunk("""{"id":1,"result":"first","jsonrpc":"2.0"}""")
    val resp2    = chunk("""{"id":2,"error":{"code":-1,"message":"oops"},"jsonrpc":"2.0"}""")
    val resp3    = chunk("""{"id":3,"result":{"nested":{"v":42}},"jsonrpc":"2.0"}""")
    val combined = Chunk.concat(List(resp1, resp2, resp3))
    val input    = List(combined)

    val expected = List(
      CompiledResponse(false, RequestID.Num(1), List(combined.take(resp1.size))),
      CompiledResponse(true, RequestID.Num(2), List(combined.drop(resp1.size).take(resp2.size))),
      CompiledResponse(false, RequestID.Num(3), List(combined.drop(resp1.size + resp2.size)))
    )

    assertEquals(extract(input), Right(expected))
  }
}
