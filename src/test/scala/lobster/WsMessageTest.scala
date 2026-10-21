// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import fs2.Chunk
import fs2.Stream
import org.http4s.websocket.WebSocketFrame

class WsMessageTest extends munit.CatsEffectSuite {

  private def fragments(chunks: Chunk[Byte]*): IO[List[WebSocketFrame]] =
    Stream.emits(chunks).covary[IO].through(LobsterServer.wsMessage).compile.toList

  test("one large chunk (a cache hit) is cut into fragments of at most 32 KiB") {
    val size = 100 * 1024
    fragments(Chunk.array(Array.fill[Byte](size)('a'))).map { frames =>
      assert(frames.forall(_.data.size <= LobsterServer.wsFragmentSize), frames.map(_.data.size))
      assertEquals(frames.map(_.data.size).sum, size.toLong)
      assert(frames.head.isInstanceOf[WebSocketFrame.Text] && !frames.head.last)
      assert(frames.tail.forall(_.isInstanceOf[WebSocketFrame.Continuation]))
      assertEquals(frames.map(_.last), List.fill(frames.size - 1)(false) :+ true)
    }
  }

  test("a small response is one final Text frame") {
    fragments(Chunk.array("""{"id":1}""".getBytes)).map { frames =>
      assertEquals(frames.map(f => (f.isInstanceOf[WebSocketFrame.Text], f.last)), List((true, true)))
    }
  }
}
