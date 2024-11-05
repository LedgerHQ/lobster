package lobster

import cats.syntax.all.*
import io.circe.Json
import io.circe.parser.decode
class JsonRPCRequestTest extends munit.FunSuite {
  test("can be deserialized from json") {
    val json = """{
                 |  "jsonrpc" : "2.0",
                 |  "id" : 1,
                 |  "method" : "getblockchaininfo",
                 |  "params" : [
                 |  ]
                 |}""".stripMargin
    val expected = JsonRPCRequest(1, "2.0".some, "getblockchaininfo", Json.fromValues(Nil))
    assertEquals(decode[JsonRPCRequest](json), Right(expected))
  }
}
