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

  test("foobar") {
    val input = List(
      chunk("""{"id":1,"error":{"code":-32603,"message":"Internal error"},"jsonrpc":"2.0"}""")
    )

    val expected = List(
      CompiledResponse(true, RequestID.Num(1), input)
    )

    assertEquals(extract(input), Right(expected))

  }
}
