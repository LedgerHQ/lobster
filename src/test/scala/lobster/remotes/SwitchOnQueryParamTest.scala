// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.syntax.all.*
import lobster.*
import lobster.Fixtures.*
import lobster.remotes.SwitchOnQueryParamTest.*
import munit.CatsEffectSuite

class SwitchOnQueryParamTest extends CatsEffectSuite {
  private val remote1 = RemoteMock(1, false)
  private val remote2 = RemoteMock(2, false)

  private val remote = RemoteClient(
    Switch.queryParam(QueryParamMatch("mevProtected", "true"), remote1, remote2, SwitchHealthMode.AlwaysEnabled)
  )

  test("Switch to the correct remote") {
    for {
      _ <- assertIO(
        remote.process(mkRequest("mevProtected" -> "true")),
        CompletedResponse.simpleMock(1).some
      )
      _ <- assertIO(
        remote.process(mkRequest("mevProtected" -> "false")),
        CompletedResponse.simpleMock(2).some
      )
      _ <- assertIO(
        remote.process(mkRequest("raclette" -> "true")),
        CompletedResponse.simpleMock(2).some
      )
    } yield ()
  }

}

object SwitchOnQueryParamTest {

  private val jrpcRequest = WireRequest(id = RequestID.Num(1), method = RpcMethod("metheod"), params = None)

  private def mkRequest(params: (String, String)*) =
    HttpRequest(uri = "uri", body = RequestBody.single(jrpcRequest), queryParams = Map(params*))
}
