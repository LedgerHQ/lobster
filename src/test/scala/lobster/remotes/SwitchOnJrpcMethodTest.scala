// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import lobster.*
import lobster.Fixtures.RemoteMock
import lobster.Fixtures.mkJrpcRequest
import munit.CatsEffectSuite
import org.http4s.Status
import scala.collection.immutable.HashSet

class SwitchOnJrpcMethodTest extends CatsEffectSuite {

  private val remote1  = RemoteMock(1, healthy = true)
  private val remote2  = RemoteMock(2, healthy = true)
  private val remote42 = RemoteMock(42, healthy = true)

  private val remote = RemoteClient(
    Switch.method(
      Map(RpcMethod("method1") -> remote1, RpcMethod("method2") -> remote2),
      remote42,
      SwitchHealthMode.AlwaysEnabled
    )
  )

  private def mkRequest(method: String) = {
    HttpRequest(
      uri = "/",
      body = RequestBody.single(mkJrpcRequest(method)),
      queryParams = Map.empty
    )
  }

  test("Switch the method to the correct remote") {

    val R1  = CompletedResponse.simpleMock(1).some
    val R2  = CompletedResponse.simpleMock(2).some
    val R42 = CompletedResponse.simpleMock(42).some

    for {
      _ <- assertIO(remote.process(mkRequest("method1")), R1)
      _ <- assertIO(remote.process(mkRequest("method2")), R2)
      _ <- assertIO(remote.process(mkRequest("method3")), R42)
    } yield ()
  }

  test("batch of heterogeneous methods are dispatched") {

    val r1 = mkJrpcRequest("method1", id = 1)
    val r2 = mkJrpcRequest("method2", id = 2)

    val request =
      HttpRequest(
        uri = "/",
        body = RequestBody.multiple(NonEmptyList.of(r1, r2)),
        queryParams = Map.empty
      )

    val expected = Some(
      CompletedResponse(
        status = Status.Ok,
        body = HashSet(
          Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 1.asJson, "result" -> 1.asJson),
          Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 2.asJson, "result" -> 2.asJson)
        )
      )
    )

    remote.process(request).flatMap { obtained =>
      IO(assertEquals(obtained, expected))
    }
  }
}
