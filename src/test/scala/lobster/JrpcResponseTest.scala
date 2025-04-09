package lobster

import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import lobster.circe.given

class JrpcResponseTest extends munit.FunSuite {
  test("can be serialized to json, omitting error") {
    val expectedJson = """{
                 |  "id" : 1,
                 |  "result" : "My super result",
                 |  "jsonrpc" : "2.0"
                 |}""".stripMargin
    val jrpcResponse = JrpcResponse(RequestID.Num(1), "My super result".asJson.some, None)
    assertEquals(jrpcResponse.asJson.toString, expectedJson)
  }

  test("can be serialized to json, omitting result") {
    val expectedJson = """{
                         |  "id" : 1,
                         |  "error" : "Rpc call in error",
                         |  "jsonrpc" : "2.0"
                         |}""".stripMargin
    val jrpcResponse = JrpcResponse(RequestID.Num(1), None, "Rpc call in error".asJson.some)
    assertEquals(jrpcResponse.asJson.toString, expectedJson)
  }

  test("can be serialized to json, omitting error but leaving deep null") {
    val expectedJson = """{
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
    val jrpcResponse = JrpcResponse(
      RequestID.Txt("ddd40d09-6d80-463e-b746-a95d8fca2fae"),
      Json
        .obj("context" -> Json.obj("slot" -> 330357014.asJson, "apiVersion" -> "2.1.9".asJson), "value" -> Json.Null)
        .some,
      None
    )
    assertEquals(jrpcResponse.asJson.toString, expectedJson)
  }
}
