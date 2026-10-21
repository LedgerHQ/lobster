// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream
import org.http4s.websocket.WebSocketFrame
import scala.concurrent.duration.*
import scodec.bits.ByteVector

class WsOutputTest extends munit.CatsEffectSuite {

  private def text(s: String, last: Boolean): WebSocketFrame = WebSocketFrame.Text(ByteVector.view(s.getBytes), last)

  private def continuation(s: String, last: Boolean): WebSocketFrame =
    WebSocketFrame.Continuation(ByteVector.view(s.getBytes), last)

  private def dataFrames(output: WsOutput, n: Int): IO[List[WebSocketFrame]] =
    output.frames.filterNot(_.isInstanceOf[WebSocketFrame.Ping]).take(n.toLong).compile.toList.timeout(5.seconds)

  test("a quiet output sends pings") {
    WsOutput.make(pingInterval = 100.millis).use { output =>
      output.frames.collectFirst { case ping: WebSocketFrame.Ping => ping }.compile.lastOrError.timeout(5.seconds).void
    }
  }

  test("the fragments of two messages do not mix") {
    WsOutput.make(30.seconds).use { output =>
      val slow =
        Stream(text("a1", last = false)) ++ Stream.sleep_[IO](200.millis) ++ Stream(continuation("a2", last = true))
      val fast = Stream.sleep_[IO](50.millis) ++ Stream(text("b", last = true))
      (dataFrames(output, 3), output.send(slow), output.send(fast)).parMapN((frames, _, _) => frames).map { frames =>
        assertEquals(frames.map(_.data.decodeUtf8Lenient), List("a1", "a2", "b"))
      }
    }
  }

  test("a message takes the connection only once its first fragment is ready") {
    WsOutput.make(30.seconds).use { output =>
      val waiting = Stream.sleep_[IO](300.millis) ++ Stream(text("late", last = true))
      val ready   = Stream.sleep_[IO](50.millis) ++ Stream(text("early", last = true))
      (dataFrames(output, 2), output.send(waiting), output.send(ready)).parMapN((frames, _, _) => frames).map {
        frames => assertEquals(frames.map(_.data.decodeUtf8Lenient), List("early", "late"))
      }
    }
  }

  test("an error before the first fragment goes to the caller") {
    WsOutput.make(30.seconds).use { output =>
      output.send(Stream.raiseError[IO](Exception("boom"))).attempt.map(result => assert(result.isLeft))
    }
  }

  test("a message cut after its first fragment closes the client with 1011") {
    WsOutput.make(30.seconds).use { output =>
      val cut = Stream(text("part", last = false)) ++ Stream.raiseError[IO](Exception("boom"))
      (output.frames.compile.toList.timeout(5.seconds), output.send(cut)).parMapN((frames, _) => frames).map { frames =>
        frames.last match
          case close: WebSocketFrame.Close => assertEquals(close.closeCode, WsCloseCode.InternalError)
          case other                       => fail(s"expected a close frame, got $other")
      }
    }
  }

  test("the frames end with the close frame of the first close") {
    WsOutput.make(30.seconds).use { output =>
      val closes = output.close(WsCloseCode.ServiceRestart, "upstream connection closed") *>
        output.close(WsCloseCode.InternalError, "ignored")
      (output.frames.compile.toList.timeout(5.seconds), closes).parMapN((frames, _) => frames).map { frames =>
        frames.last match
          case close: WebSocketFrame.Close => assertEquals(close.closeCode, WsCloseCode.ServiceRestart)
          case other                       => fail(s"expected a close frame, got $other")
      }
    }
  }
}
