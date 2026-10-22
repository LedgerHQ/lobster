// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.Resource.ExitCase
import java.util.concurrent.TimeoutException

class WsClientsTest extends munit.FunSuite {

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
}
