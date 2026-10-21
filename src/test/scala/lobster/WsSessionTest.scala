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

class WsSessionTest extends munit.CatsEffectSuite {

  private def text(s: String, last: Boolean): WebSocketFrame = WebSocketFrame.Text(ByteVector.view(s.getBytes), last)

  private def continuation(s: String, last: Boolean): WebSocketFrame =
    WebSocketFrame.Continuation(ByteVector.view(s.getBytes), last)

  private def dataFrames(session: WsSession, n: Int): IO[List[WebSocketFrame]] =
    session.frames.filterNot(_.isInstanceOf[WebSocketFrame.Ping]).take(n.toLong).compile.toList.timeout(5.seconds)

  test("a quiet session sends pings") {
    WsSession.make(pingInterval = 100.millis).use { session =>
      session.frames.collectFirst { case ping: WebSocketFrame.Ping => ping }.compile.lastOrError.timeout(5.seconds).void
    }
  }

  test("the fragments of two messages do not mix") {
    WsSession.make().use { session =>
      val slow =
        Stream(text("a1", last = false)) ++ Stream.sleep_[IO](200.millis) ++ Stream(continuation("a2", last = true))
      val fast = Stream.sleep_[IO](50.millis) ++ Stream(text("b", last = true))
      (dataFrames(session, 3), session.send(slow), session.send(fast)).parMapN((frames, _, _) => frames).map { frames =>
        assertEquals(frames.map(_.data.decodeUtf8Lenient), List("a1", "a2", "b"))
      }
    }
  }

  test("a message takes the connection only once its first fragment is ready") {
    WsSession.make().use { session =>
      val waiting = Stream.sleep_[IO](300.millis) ++ Stream(text("late", last = true))
      val ready   = Stream.sleep_[IO](50.millis) ++ Stream(text("early", last = true))
      (dataFrames(session, 2), session.send(waiting), session.send(ready)).parMapN((frames, _, _) => frames).map {
        frames => assertEquals(frames.map(_.data.decodeUtf8Lenient), List("early", "late"))
      }
    }
  }

  test("an error before the first fragment goes to the caller") {
    WsSession.make().use { session =>
      session.send(Stream.raiseError[IO](Exception("boom"))).attempt.map(result => assert(result.isLeft))
    }
  }

  test("a message cut after its first fragment closes the client with 1011") {
    WsSession.make().use { session =>
      val cut = Stream(text("part", last = false)) ++ Stream.raiseError[IO](Exception("boom"))
      (session.frames.compile.toList.timeout(5.seconds), session.send(cut)).parMapN((frames, _) => frames).map {
        frames =>
          frames.last match
            case close: WebSocketFrame.Close => assertEquals(close.closeCode, WsCloseCode.InternalError)
            case other                       => fail(s"expected a close frame, got $other")
      }
    }
  }

  test("the frames end with the close frame of the first close") {
    WsSession.make().use { session =>
      val closes = session.close(WsCloseCode.ServiceRestart, "upstream connection closed") *>
        session.close(WsCloseCode.InternalError, "ignored")
      (session.frames.compile.toList.timeout(5.seconds), closes).parMapN((frames, _) => frames).map { frames =>
        frames.last match
          case close: WebSocketFrame.Close => assertEquals(close.closeCode, WsCloseCode.ServiceRestart)
          case other                       => fail(s"expected a close frame, got $other")
      }
    }
  }

  test("an ordered delivery waits until the response is written") {
    WsSession.make().use { session =>
      for
        reader <- session.ordered(RequestID.Num(1), 5.seconds)(IO.unit).timed.start
        _      <- IO.sleep(200.millis) *> session.markWritten(List(RequestID.Num(1)))
        took   <- reader.joinWithNever
      yield assert(took._1 >= 200.millis, took._1)
    }
  }
}
