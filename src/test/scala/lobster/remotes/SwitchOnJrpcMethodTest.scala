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
      IndexedSeq(RpcMethod("method1") -> remote1, RpcMethod("method2") -> remote2),
      remote42,
      SwitchHealthMode.AlwaysEnabled
    )
  )

  private val regexpRemote = RemoteClient(
    Switch.method(
      IndexedSeq(RpcMethod("eth_.*") -> remote1, RpcMethod("net_.*") -> remote2),
      remote42,
      SwitchHealthMode.AlwaysEnabled,
      RoutingMode.Regexp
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

  test("Regexp: eth_* routes to remote1") {
    val R1 = CompletedResponse.simpleMock(1).some
    for {
      _ <- assertIO(regexpRemote.process(mkRequest("eth_call")), R1)
      _ <- assertIO(regexpRemote.process(mkRequest("eth_getLogs")), R1)
      _ <- assertIO(regexpRemote.process(mkRequest("eth_getBlockByNumber")), R1)
    } yield ()
  }

  test("Regexp: net_* routes to remote2") {
    val R2 = CompletedResponse.simpleMock(2).some
    assertIO(regexpRemote.process(mkRequest("net_version")), R2)
  }

  test("Regexp: unmatched method routes to default") {
    val R42 = CompletedResponse.simpleMock(42).some
    assertIO(regexpRemote.process(mkRequest("debug_traceTransaction")), R42)
  }

  test("Regexp: batch of heterogeneous methods are dispatched") {
    val r1 = mkJrpcRequest("eth_call", id = 1)
    val r2 = mkJrpcRequest("net_version", id = 2)

    val request = HttpRequest(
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

    regexpRemote.process(request).flatMap(obtained => IO(assertEquals(obtained, expected)))
  }
}
