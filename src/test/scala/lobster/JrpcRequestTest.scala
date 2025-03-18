package lobster

import cats.syntax.all.*
import io.circe.Json
import io.circe.parser.decode
import lobster.circe.Codecs.given

class JrpcRequestTest extends munit.FunSuite {
  test("can be deserialized from json") {
    val json = """{
                 |  "jsonrpc" : "2.0",
                 |  "id" : 1,
                 |  "method" : "getblockchaininfo",
                 |  "params" : [
                 |  ]
                 |}""".stripMargin
    val expected = JrpcRequest(1, "getblockchaininfo", Json.fromValues(Nil).some)
    assertEquals(decode[JrpcRequest](json), Right(expected))
  }

  test("can be deserialized from json without params") {
    val json = """{
                 |  "jsonrpc" : "2.0",
                 |  "id" : 1,
                 |  "method" : "getblockchaininfo"
                 |}""".stripMargin
    val expected = JrpcRequest(1, "getblockchaininfo", None)
    assertEquals(decode[JrpcRequest](json), Right(expected))
  }
}
