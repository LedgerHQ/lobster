package lobster

import cats.syntax.all.*
import io.circe.syntax.*
import lobster.circe.Codecs.given

class JrpcResponseTest extends munit.FunSuite {
  test("can be serialized to json, omitting error") {
    val expectedJson = """{
                 |  "id" : 1,
                 |  "result" : "My super result",
                 |  "jsonrpc" : "2.0"
                 |}""".stripMargin
    val jrpcResponse = JrpcResponse(1, "My super result".asJson.some, None)
    assertEquals(jrpcResponse.asJson.toString, expectedJson)
  }

  test("can be serialized to json, omitting result") {
    val expectedJson = """{
                         |  "id" : 1,
                         |  "error" : "Rpc call in error",
                         |  "jsonrpc" : "2.0"
                         |}""".stripMargin
    val jrpcResponse = JrpcResponse(1, None, "Rpc call in error".asJson.some)
    assertEquals(jrpcResponse.asJson.toString, expectedJson)
  }
}
