// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import io.circe.Json

class DenyTest extends munit.CatsEffectSuite {

  private def errorOf(frame: ResponseFrame): Option[(RequestID, Int, ErrorSource)] =
    frame match
      case ResponseFrame.ErrorBodyEnd(_, ctx: IDContext.Found, ErrorContext(source, Some(code), _)) =>
        Some((ctx.value, code, source))
      case _ => None

  test("every method gets -32601, as a policy refusal") {
    val body = RequestBody.multiple(
      NonEmptyList.of(Fixtures.mkJrpcRequest("eth_call", id = 1), Fixtures.mkJrpcRequest("eth_chainId", id = 2))
    )
    Deny(RPCRequest(WireBody.Built(body))).compile.toList.map { frames =>
      assertEquals(
        frames.map(errorOf),
        List(
          Some((RequestID.Num(1), JrpcErrors.MethodNotFound, ErrorSource.Policy)),
          Some((RequestID.Num(2), JrpcErrors.MethodNotFound, ErrorSource.Policy))
        )
      )
    }
  }

  test("the error message names the method") {
    Deny(
      RPCRequest(
        WireBody.Built(RequestBody.single(Fixtures.mkJrpcRequest("debug_traceCall", params = Some(Json.arr()))))
      )
    ).compile.lastOrError
      .map(frame => assert(new String(frame.bytes.toArray, "UTF-8").contains("debug_traceCall"), frame))
  }

  test("a Switch with a Deny default allows only its branches") {
    val allowed = Fixtures.RemoteMock(1, healthy = true)
    val switch  = Switch.method(Vector(RpcMethod("eth_chainId") -> allowed), Deny, SwitchHealthMode.AlwaysEnabled)
    for
      ok <- switch(RPCRequest(WireBody.Built(RequestBody.single(Fixtures.mkJrpcRequest("eth_chainId"))))).compile.toList
      denied <- switch(
        RPCRequest(WireBody.Built(RequestBody.single(Fixtures.mkJrpcRequest("eth_call"))))
      ).compile.toList
    yield
      assert(ok.nonEmpty && ok.forall(errorOf(_).isEmpty), ok)
      assertEquals(denied.flatMap(errorOf).map(_._2), List(JrpcErrors.MethodNotFound))
  }
}
