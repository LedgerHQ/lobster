// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import org.http4s.websocket.WebSocketFrame
import scala.concurrent.duration.*

class WsSessionTest extends munit.CatsEffectSuite {

  test("a quiet session sends pings") {
    WsSession.make(pingInterval = 100.millis).use { session =>
      session.frames.collectFirst { case ping: WebSocketFrame.Ping => ping }.compile.lastOrError.timeout(5.seconds).void
    }
  }

  test("the frames end with the close frame of the first close") {
    WsSession.make().use { session =>
      for
        _      <- session.send(WebSocketFrame.Text("a"))
        _      <- session.close(WsCloseCode.ServiceRestart, "upstream connection closed")
        _      <- session.close(WsCloseCode.PolicyViolation, "ignored")
        frames <- session.frames.compile.toList.timeout(5.seconds)
      yield frames.last match
        case close: WebSocketFrame.Close => assertEquals(close.closeCode, WsCloseCode.ServiceRestart)
        case other                       => fail(s"expected a close frame, got $other")
    }
  }

  test("a client that does not read is closed with 1008") {
    WsSession.make(outboundQueueSize = 1, slowClientTimeout = 100.millis).use { session =>
      for
        _      <- session.send(WebSocketFrame.Text("fills the queue"))
        _      <- session.send(WebSocketFrame.Text("waits, then closes the session"))
        frames <- session.frames.compile.toList.timeout(5.seconds)
      yield frames.last match
        case close: WebSocketFrame.Close => assertEquals(close.closeCode, WsCloseCode.PolicyViolation)
        case other                       => fail(s"expected a close frame, got $other")
    }
  }
}
