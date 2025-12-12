// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.syntax.all.*
import io.circe.Encoder
import io.circe.Json
import io.circe.syntax.*
import lobster.circe.given

class JrpcResponseTest extends munit.FunSuite {

  def checkEncode[A: Encoder](input: String)(expected: A): Unit = {
    val parsed = io.circe.parser.parse(input) match
      case Left(error)  => fail(s"Failed to parse JSON: $error")
      case Right(value) => value

    assertEquals(parsed, expected.asJson)
  }

  test("can be serialized to json, omitting error") {
    checkEncode {
      """{
         |  "id" : 1,
         |  "result" : "My super result",
         |  "jsonrpc" : "2.0"
         |}""".stripMargin
    } {
      WireResponse(
        RequestID.Num(1),
        "My super result".asJson.some,
        None
      )
    }
  }

  test("can be serialized to json, omitting result") {
    checkEncode {
      """{
         |  "id" : 1,
         |  "error" : {
         |    "code": 1,
         |    "message": "Rpc call in error"
         |  },
         |  "jsonrpc" : "2.0"
         |}""".stripMargin
    } {
      WireResponse(
        RequestID.Num(1),
        None,
        Some(JrpcError(1, "Rpc call in error", None))
      )
    }
  }

  test("can be serialized to json, omitting error but leaving deep null") {
    checkEncode {
      """{
         |  "id" : "ddd40d09-6d80-463e-b746-a95d8fca2fae",
         |  "result" : {
         |    "context" : {
         |      "slot" : 330357014,
         |      "apiVersion" : "2.1.9"
         |    },
         |    "value" : null
         |  },
         |  "jsonrpc" : "2.0"
         |}""".stripMargin
    } {
      WireResponse(
        RequestID.Txt("ddd40d09-6d80-463e-b746-a95d8fca2fae"),
        Json
          .obj("context" -> Json.obj("slot" -> 330357014.asJson, "apiVersion" -> "2.1.9".asJson), "value" -> Json.Null)
          .some,
        None
      )
    }
  }
}
