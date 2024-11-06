package lobster.http4s

import cats.effect.IO
import io.circe.Json
import lobster.HttpRequest
import lobster.BatchedJrpcRequest
import munit.CatsEffectSuite
import org.http4s.Request as Http4sRequest
import org.http4s.implicits.uri
import cats.syntax.all.*
import lobster.JrpcRequest

class FrontendTest extends CatsEffectSuite {
  test("can adapt batched jrpc request") {
    val actual = Frontend.adaptRequest(
      Http4sRequest[IO](uri = uri"/foo").withEntity("""[{"id":1,"jsonrpc":"2.0","method":"method","params":null}]""")
    )
    val expected = JrpcRequest(
      id = 1,
      jsonrpc = "2.0".some,
      method = "method",
      params = Json.Null
    )
    assertIO(actual, Right(HttpRequest(uri = "/foo", body = expected.pure)))
  }

  // TODO make this test actually accept a non-batched request
  test("can not adapt not batched jrpc request") {

  }
}
