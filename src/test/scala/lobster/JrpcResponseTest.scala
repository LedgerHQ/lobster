// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import fs2.Chunk
import io.circe.Json
import io.circe.parser

class JrpcResponseTest extends munit.FunSuite {

  private def parseRaw(raw: Chunk[Byte]): Json =
    parser.parse(new String(raw.toArray, "UTF-8")).fold(e => fail(e.toString), identity)

  test("errorResponse serializes the error, omitting null fields") {
    val frame = ResponseFrame.lobsterErrorResponse(RequestID.Num(1), JrpcError(1, "Rpc call in error", None))
    val json  = parseRaw(frame.raw)
    assertEquals(json.hcursor.get[String]("jsonrpc"), Right("2.0"))
    assertEquals(json.hcursor.get[Int]("id"), Right(1))
    assertEquals(json.hcursor.downField("error").get[Int]("code"), Right(1))
    assertEquals(json.hcursor.downField("error").get[String]("message"), Right("Rpc call in error"))
    assert(json.hcursor.downField("error").downField("data").focus.isEmpty)
    assert(json.hcursor.downField("result").focus.isEmpty)
    assert(frame.isInstanceOf[ResponseFrame.Error])
  }

  test("errorResponse with string id") {
    val frame = ResponseFrame.lobsterErrorResponse(RequestID.Txt("ddd40d09"), JrpcError(-32603, "Internal error", None))
    val json  = parseRaw(frame.raw)
    assertEquals(json.hcursor.get[String]("id"), Right("ddd40d09"))
    assertEquals(json.hcursor.downField("error").get[Int]("code"), Right(-32603))
    assert(frame.isInstanceOf[ResponseFrame.Error])
  }

  test("errorResponse with error data") {
    val data  = Json.obj("detail" -> Json.fromString("oops"))
    val frame = ResponseFrame.lobsterErrorResponse(RequestID.Num(2), JrpcError(-32000, "Custom", Some(data)))
    val json  = parseRaw(frame.raw)
    assertEquals(json.hcursor.downField("error").get[Json]("data"), Right(data))
  }
}
