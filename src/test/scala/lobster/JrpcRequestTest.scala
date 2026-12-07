// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.circe.Json
import io.circe.parser.decode
import lobster.circe.given

class JrpcRequestTest extends munit.FunSuite {
  given ParserMode = ParserMode.Strict
  test("can be deserialized from json") {
    val json = """{
                 |  "jsonrpc" : "2.0",
                 |  "id" : 1,
                 |  "method" : "getblockchaininfo",
                 |  "params" : [
                 |  ]
                 |}""".stripMargin
    val expected = WireRequest(RequestID.Num(1), RpcMethod("getblockchaininfo"), Json.fromValues(Nil).some)
    assertEquals(decode[WireRequest](json), Right(expected))
  }

  test("can be deserialized from json with string id") {
    val json =
      """{
        |  "jsonrpc" : "2.0",
        |  "id" : "test1",
        |  "method" : "getblockchaininfo",
        |  "params" : [
        |  ]
        |}""".stripMargin
    val expected = WireRequest(RequestID.Txt("test1"), RpcMethod("getblockchaininfo"), Json.fromValues(Nil).some)
    assertEquals(decode[WireRequest](json), Right(expected))
  }

  test("can be deserialized from json without params") {
    val json = """{
                 |  "jsonrpc" : "2.0",
                 |  "id" : 1,
                 |  "method" : "getblockchaininfo"
                 |}""".stripMargin
    val expected = WireRequest(RequestID.Num(1), RpcMethod("getblockchaininfo"), None)
    assertEquals(decode[WireRequest](json), Right(expected))
  }

  test("batch can be deserialized") {
    val json = """[{
                 |  "jsonrpc" : "2.0",
                 |  "id" : 1,
                 |  "method" : "getblockchaininfo"
                 |}]""".stripMargin
    val expected =
      RequestBody.multiple(NonEmptyList.one(WireRequest(RequestID.Num(1), RpcMethod("getblockchaininfo"), None)))
    assertEquals(decode[RequestBody](json), Right(expected))
  }

  test("single can be deserialized") {
    val json = """{
                 |  "jsonrpc" : "2.0",
                 |  "id" : 1,
                 |  "method" : "getblockchaininfo"
                 |}""".stripMargin
    val expected = RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("getblockchaininfo"), None))
    assertEquals(decode[RequestBody](json), Right(expected))
  }

  test("empty array fails RequestBody decoding") {
    assert(decode[RequestBody]("[]").isLeft)
  }

  test("Encoder[WireRequest] drops top-level null fields while preserving nested nulls in params") {
    import io.circe.syntax.*
    val wire = WireRequest(RequestID.Num(1), RpcMethod("eth_call"), Some(Json.obj("to" -> Json.Null)), jsonrpc = None)
    val encoded = wire.asJson
    assertEquals(encoded.hcursor.downField("jsonrpc").focus, None)
    assertEquals(encoded.hcursor.downField("params").downField("to").focus, Some(Json.Null))
  }
}
