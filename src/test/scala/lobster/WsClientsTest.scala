// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.Resource
import cats.effect.Resource.ExitCase
import fs2.Stream
import java.util.concurrent.TimeoutException
import org.http4s.websocket.WebSocketFrame
import org.typelevel.otel4s.sdk.testkit.metrics.MetricsTestkit
import scodec.bits.ByteVector

class WsClientsTest extends munit.CatsEffectSuite {

  test("the close code that Lobster sent gives the close reason") {
    assertEquals(WsClients.closeReason(Some(WsCloseCode.ServiceRestart), ExitCase.Succeeded), "upstream")
    assertEquals(WsClients.closeReason(Some(WsCloseCode.InternalError), ExitCase.Succeeded), "error")
  }

  test("without a close code, an idle timeout is idle and any other end is a client that left") {
    assertEquals(WsClients.closeReason(None, ExitCase.Errored(TimeoutException("read"))), "idle")
    assertEquals(WsClients.closeReason(None, ExitCase.Errored(Exception("Reached End Of Stream"))), "client")
    assertEquals(WsClients.closeReason(None, ExitCase.Canceled), "client")
    assertEquals(WsClients.closeReason(None, ExitCase.Succeeded), "client")
  }

  private def text(s: String, last: Boolean = true): WebSocketFrame =
    WebSocketFrame.Text(ByteVector(s.getBytes), last)

  // Runs `body` on one session of a client whose frames are read, and returns its recorded notifications.
  private def notificationsOf(body: WsSession => IO[Unit]): IO[List[Double]] =
    MetricsTestkit.inMemory[IO]().use { testkit =>
      for
        meter <- testkit.meterProvider.get("test")
        _     <- WsClients.make(meter).use { clients =>
          clients.connect(UserAgent.Unknown).use {
            case Some(session) => session.output.frames.compile.drain.start.flatMap(_ => body(session))
            case None          => IO.raiseError(Exception("no session"))
          }
        }
        metrics <- testkit.collectMetrics
      yield MetricsProbe.histogramSums(metrics.toList, "lobster_ws_connection_notifications").map(_._2)
    }

  test("a notification cut after its first fragment is not counted") {
    notificationsOf { session =>
      session.sendNotification(Stream(text("{\"a\":", last = false)) ++ Stream.raiseError[IO](Exception("cut")))
    }.map(assertEquals(_, List(0.0)))
  }

  test("a notification written whole is counted") {
    notificationsOf(_.sendNotification(Stream(text("{}")))).map(assertEquals(_, List(1.0)))
  }

  test("a notification sent while the session closes its remotes is counted") {
    val key = WsSession.Key[Unit]()
    notificationsOf { session =>
      session.resource(key, Resource.onFinalize(session.sendNotification(Stream(text("{}")))))
    }.map(assertEquals(_, List(1.0)))
  }
}
