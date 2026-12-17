// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.data.NonEmptyList
import io.circe.Json
import io.circe.parser.parse as parseJson
import io.circe.syntax.*
import lobster.*
import lobster.Fixtures.*
import lobster.remotes.SwitchOnParamTest.*
import munit.CatsEffectSuite
import org.http4s.Status
import scala.collection.immutable.HashSet

class SwitchOnParamTest extends CatsEffectSuite {
  private val uncached = RemoteMock(1, false)
  private val special  = RemoteMock(2, false)
  private val cached   = RemoteMock(99, false)

  private def mkSwitch(path: String, branches: Map[String, Remote]): RemoteClient =
    RemoteClient(
      Switch
        .param(path, branches, cached, SwitchHealthMode.AlwaysEnabled)
        .fold(err => throw new IllegalArgumentException(err), identity)
    )

  private val commitmentSwitch = mkSwitch(
    "$[1].commitment",
    Map("confirmed" -> uncached, "processed" -> special)
  )

  test("routes to the matching branch on nested array + object JSONPath") {
    for {
      _ <- assertIO(
        commitmentSwitch.process(
          mkSingle("""["5xSig", {"encoding": "jsonParsed", "commitment": "confirmed"}]""")
        ),
        CompletedResponse.simpleMock(1)
      )
      _ <- assertIO(
        commitmentSwitch.process(
          mkSingle("""["5xSig", {"commitment": "processed"}]""")
        ),
        CompletedResponse.simpleMock(2)
      )
    } yield ()
  }

  test("falls back to default when value is not in branches (e.g. finalized)") {
    assertIO(
      commitmentSwitch.process(
        mkSingle("""["5xSig", {"encoding": "jsonParsed", "commitment": "finalized"}]""")
      ),
      CompletedResponse.simpleMock(99)
    )
  }

  test("falls back to default when commitment field, second param, or params is absent") {
    for {
      _ <- assertIO(
        commitmentSwitch.process(mkSingle("""["5xSig", {"encoding": "jsonParsed"}]""")),
        CompletedResponse.simpleMock(99)
      )
      _ <- assertIO(
        commitmentSwitch.process(mkSingle("""["5xSig"]""")),
        CompletedResponse.simpleMock(99)
      )
      _ <- assertIO(
        commitmentSwitch.process(mkSingleNoParams),
        CompletedResponse.simpleMock(99)
      )
    } yield ()
  }

  test("routes top-level array element (e.g. EVM block tag)") {
    val evmSwitch = mkSwitch("$[0]", Map("latest" -> uncached, "pending" -> special))
    for {
      _ <- assertIO(evmSwitch.process(mkSingle("""["latest", false]""")), CompletedResponse.simpleMock(1))
      _ <- assertIO(evmSwitch.process(mkSingle("""["pending", false]""")), CompletedResponse.simpleMock(2))
      _ <- assertIO(evmSwitch.process(mkSingle("""["0x1234", false]""")), CompletedResponse.simpleMock(99))
    } yield ()
  }

  test("routes named object params (e.g. $.commitment)") {
    val objSwitch = mkSwitch("$.commitment", Map("confirmed" -> uncached))
    for {
      _ <- assertIO(objSwitch.process(mkSingle("""{"commitment": "confirmed"}""")), CompletedResponse.simpleMock(1))
      _ <- assertIO(objSwitch.process(mkSingle("""{"commitment": "finalized"}""")), CompletedResponse.simpleMock(99))
    } yield ()
  }

  test("matches boolean and numeric leaf values") {
    val scalarSwitch = mkSwitch("$[0]", Map("true" -> uncached, "42" -> special))
    for {
      _ <- assertIO(scalarSwitch.process(mkSingle("""[true]""")), CompletedResponse.simpleMock(1))
      _ <- assertIO(scalarSwitch.process(mkSingle("""[42]""")), CompletedResponse.simpleMock(2))
      _ <- assertIO(scalarSwitch.process(mkSingle("""[false]""")), CompletedResponse.simpleMock(99))
    } yield ()
  }

  test("rejects malformed and unsupported JSONPath expressions") {
    assert(ParamSwitch.parsePath("").isLeft)
    assert(ParamSwitch.parsePath("$").isLeft)
    assert(ParamSwitch.parsePath("1.commitment").isLeft)
    assert(ParamSwitch.parsePath("$[-1]").isLeft)
    assert(ParamSwitch.parsePath("$[abc]").isLeft)
    assert(ParamSwitch.parsePath("$[1].").isLeft)
    assert(ParamSwitch.parsePath("$.*").isLeft)
    assert(ParamSwitch.parsePath("$[0].*").isLeft)
    assert(ParamSwitch.parsePath("$[*]").isLeft)
    assert(ParamSwitch.parsePath("$.foo bar").isLeft)
    assert(ParamSwitch.parsePath("$..commitment").isLeft)
    assert(ParamSwitch.parsePath("$.123").isLeft)
  }

  test("splits a batch across branches based on each item's params") {
    val batch = RPCRequest(
      WireBody.Built(
        RequestBody.multiple(
          NonEmptyList.of(
            WireRequest(
              RequestID.Num(1),
              RpcMethod("getTransaction"),
              parse("""["sig1", {"commitment": "confirmed"}]""")
            ),
            WireRequest(
              RequestID.Num(2),
              RpcMethod("getTransaction"),
              parse("""["sig2", {"commitment": "finalized"}]""")
            ),
            WireRequest(RequestID.Num(3), RpcMethod("getTransaction"), parse("""["sig3"]"""))
          )
        )
      )
    )

    val expected = CompletedResponse(
      status = Status.Ok,
      body = HashSet(
        Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 1.asJson, "result" -> 1.asJson),
        Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 2.asJson, "result" -> 99.asJson),
        Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 3.asJson, "result" -> 99.asJson)
      )
    )

    assertIO(commitmentSwitch.process(batch), expected)
  }
}

object SwitchOnParamTest {
  private def parse(raw: String): Option[Json] =
    Some(parseJson(raw).fold(err => throw new IllegalArgumentException(err.message), identity))

  private def mkSingle(rawParams: String): RPCRequest =
    RPCRequest(
      WireBody.Built(
        RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("getTransaction"), parse(rawParams)))
      )
    )

  private val mkSingleNoParams: RPCRequest =
    RPCRequest(
      WireBody.Built(
        RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("getTransaction"), None))
      )
    )
}
