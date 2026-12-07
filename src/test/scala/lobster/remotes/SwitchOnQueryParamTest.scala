// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import lobster.*
import lobster.Fixtures.*
import lobster.remotes.SwitchOnQueryParamTest.*
import munit.CatsEffectSuite

class SwitchOnQueryParamTest extends CatsEffectSuite {
  private val remote1  = RemoteMock(1, false)
  private val remote2  = RemoteMock(2, false)
  private val remote3  = RemoteMock(3, false)
  private val fallback = RemoteMock(99, false)

  private val remote = RemoteClient(
    Switch.queryParam(
      "mevProvider",
      Map("blink" -> remote1, "merkle" -> remote2, "flashbots" -> remote3),
      fallback,
      SwitchHealthMode.AlwaysEnabled
    )
  )

  test("routes to the matching branch") {
    for {
      _ <- assertIO(remote.process(mkRequest("mevProvider" -> "blink")), CompletedResponse.simpleMock(1))
      _ <- assertIO(remote.process(mkRequest("mevProvider" -> "merkle")), CompletedResponse.simpleMock(2))
      _ <- assertIO(remote.process(mkRequest("mevProvider" -> "flashbots")), CompletedResponse.simpleMock(3))
    } yield ()
  }

  test("falls back to default when value is unknown") {
    assertIO(remote.process(mkRequest("mevProvider" -> "unknown")), CompletedResponse.simpleMock(99))
  }

  test("falls back to default when key is missing") {
    assertIO(remote.process(mkRequest("other" -> "blink")), CompletedResponse.simpleMock(99))
  }

  test("falls back to default when no query params") {
    assertIO(remote.process(mkRequest()), CompletedResponse.simpleMock(99))
  }
}

object SwitchOnQueryParamTest {

  private val jrpcRequest = WireRequest(id = RequestID.Num(1), method = RpcMethod("metheod"), params = None)

  private def mkRequest(params: (String, String)*) =
    RPCRequest(body = WireBody.Built(RequestBody.single(jrpcRequest)), metadata = Map(params*))
}
