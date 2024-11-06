package lobster.http4s

import cats.effect.IO
import io.circe.Json
import lobster.HttpRequest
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

  // TODO make this test actually accept a non-batched request, but the adapted response must match the request:
  //   [] => [] a batch request has a batched response
  //   {} => {} a single request has a single response (not batched)
  test("can not adapt not batched jrpc request") {
    val actual = Frontend.adaptRequest(
      Http4sRequest[IO](uri = uri"/foo").withEntity("""{"id":1,"jsonrpc":"2.0","method":"method","params":null}""")
    )
    assertIOBoolean(actual.map(_.isLeft))
  }
}
