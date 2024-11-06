package lobster

import cats.syntax.all.*
import io.circe.Json
import io.circe.parser.decode
class JrpcRequestTest extends munit.FunSuite {
  test("can be deserialized from json") {
    val json = """{
                 |  "jsonrpc" : "2.0",
                 |  "id" : 1,
                 |  "method" : "getblockchaininfo",
                 |  "params" : [
                 |  ]
                 |}""".stripMargin
    val expected = JrpcRequest(1, "2.0".some, "getblockchaininfo", Json.fromValues(Nil))
    assertEquals(decode[JrpcRequest](json), Right(expected))
  }
}
