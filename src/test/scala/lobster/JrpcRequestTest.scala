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

  test("preserves string type for numeric string id") {
    import io.circe.syntax.*
    val json =
      """{
        |  "jsonrpc" : "2.0",
        |  "id" : "522",
        |  "method" : "getBalance",
        |  "params" : []
        |}""".stripMargin
    val expected = WireRequest(RequestID.Txt("522"), RpcMethod("getBalance"), Json.fromValues(Nil).some)
    val decoded  = decode[WireRequest](json)
    assertEquals(decoded, Right(expected))
    assertEquals(decoded.toOption.get.asJson.hcursor.downField("id").focus, Some(Json.fromString("522")))
  }

  test("coerces numeric string id to number when RequestIdMode.CoerceNumericString is enabled") {
    given RequestIdMode = RequestIdMode.CoerceNumericString
    val json            =
      """{
        |  "jsonrpc" : "2.0",
        |  "id" : "522",
        |  "method" : "getBalance",
        |  "params" : []
        |}""".stripMargin
    val expected = WireRequest(RequestID.Num(522), RpcMethod("getBalance"), Json.fromValues(Nil).some)
    assertEquals(decode[WireRequest](json), Right(expected))
  }

  test("RequestID decoder rejects non-string, non-number JSON values") {
    assert(decode[RequestID]("null").isLeft)
    assert(decode[RequestID]("true").isLeft)
    assert(decode[RequestID]("{}").isLeft)
    assert(decode[RequestID]("[]").isLeft)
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
