package lobster.http4s

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import lobster.HttpRequest
import lobster.JrpcRequest
import lobster.http4s.server.Adapter
import munit.CatsEffectSuite
import org.http4s.Request as Http4sRequest
import org.http4s.implicits.uri

class AdapterTest extends CatsEffectSuite {
  test("can adapt batched jrpc request") {
    val actual = Adapter.adaptRequest(
      Http4sRequest[IO](uri = uri"/foo?bar=baz&qux=quux#fragment")
        .withEntity("""[{"id":1,"jsonrpc":"2.0","method":"method","params":null}]""")
    )
    val expected = JrpcRequest(id = 1, method = "method", params = Json.Null)
    assertIO(actual, Right(HttpRequest(uri = "/foo", body = expected.pure, Map("bar" -> "baz", "qux" -> "quux"))))
  }

  // TODO make this test actually accept a non-batched request, but the adapted response must match the request:
  //   [] => [] a batch request has a batched response
  //   {} => {} a single request has a single response (not batched)
  test("can not adapt not batched jrpc request") {
    val actual = Adapter.adaptRequest(
      Http4sRequest[IO](uri = uri"/foo").withEntity("""{"id":1,"jsonrpc":"2.0","method":"method","params":null}""")
    )
    assertIOBoolean(actual.map(_.isLeft))
  }
}
