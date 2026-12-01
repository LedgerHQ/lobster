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
        case ResponseFrame.Header(_, None) :: ResponseFrame
              .Body(_, None) :: ResponseFrame.BodyEnd(_, Some(ctx), _, None) :: Nil =>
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
        out.lastOption.collect { case ResponseFrame.BodyEnd(_, Some(ctx), _, None) => ctx.value },
        Some(RequestID.Num(3))
      )
    }
  }
}
