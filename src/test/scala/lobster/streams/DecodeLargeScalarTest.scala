// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package streams

import cats.effect.IO
import fs2.Chunk
import fs2.Stream

// A string `result` must stream: `decode` emits its Header before the closing quote arrives.
class DecodeLargeScalarTest extends munit.CatsEffectSuite {

  private def frames(chunks: String*): IO[List[ResponseFrame]] =
    Stream
      .emits(chunks.map(c => Chunk.array(c.getBytes("UTF-8"))))
      .flatMap(Stream.chunk)
      .covary[IO]
      .through(decode)
      .compile
      .toList

  private def bytes(frames: List[ResponseFrame]): String =
    new String(frames.flatMap(_.bytes.toList).toArray, "UTF-8")

  test("a string result is streamed before its closing quote") {
    val parts = List("""{"jsonrpc":"2.0","id":1,"result":"0xab""", "abababab", """ab"}""")
    frames(parts*).map { out =>
      out match
        case ResponseFrame.Header(_, _) :: ResponseFrame
              .Body(_, _) :: ResponseFrame.BodyEnd(_, ctx: IDContext.Found, _) :: Nil =>
          assertEquals(ctx.value, RequestID.Num(1))
        case other => fail(s"expected Header, Body, BodyEnd; got $other")
      assertEquals(bytes(out), parts.mkString)
    }
  }

  test("a null result cut inside the literal stays an Error") {
    frames("""{"jsonrpc":"2.0","id":2,"result":nu""", """ll}""").map { out =>
      assert(out.nonEmpty && out.forall(_.isError), out)
    }
  }

  test("a string result whose quote is not there yet waits") {
    frames("""{"jsonrpc":"2.0","id":3,"result":""", """ "abc"}""").map { out =>
      assertEquals(
        out.lastOption.collect { case ResponseFrame.BodyEnd(_, ctx: IDContext.Found, _) => ctx.value },
        Some(RequestID.Num(3))
      )
    }
  }

  test("a string result with whitespace before the quote streams from a non-zero ArraySlice offset") {
    val first  = """{"jsonrpc":"2.0","id":1,"result":1}"""
    val second = """{"jsonrpc":"2.0","id":2,"result": \n\t "0xab"""
    val part1  = s"[$first,$second".replace("\\n", "\n").replace("\\t", "\t")
    val part2  = "cd"
    val part3  = """ef"}]"""
    val padded = ("XXXX" + part1).getBytes("UTF-8")
    val chunk1 = Chunk.ArraySlice(padded, 4, padded.length - 4)
    val chunk2 = Chunk.array(part2.getBytes("UTF-8"))
    val chunk3 = Chunk.array(part3.getBytes("UTF-8"))

    Stream
      .emits(List(chunk1, chunk2, chunk3))
      .flatMap(Stream.chunk)
      .covary[IO]
      .through(decode)
      .compile
      .toList
      .map { out =>
        // First object completes in chunk1 (Header + BodyEnd), second object streams Header (chunk1), Body (chunk2), BodyEnd (chunk3)
        out match
          case ResponseFrame.Header(_, _) :: ResponseFrame.BodyEnd(_, ctx1: IDContext.Found, _) ::
              ResponseFrame.Header(_, _) :: ResponseFrame
                .Body(_, _) :: ResponseFrame.BodyEnd(_, ctx2: IDContext.Found, _) :: Nil =>
            assertEquals(ctx1.value, RequestID.Num(1))
            assertEquals(ctx2.value, RequestID.Num(2))
          case other => fail(s"expected Header, BodyEnd, Header, Body, BodyEnd; got $other")
      }
  }
}
