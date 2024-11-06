package lobster.http4s

import cats.effect.IO
import io.circe.Json
import lobster.Fixtures
import lobster.HttpRequest
import lobster.JsonRPCRequest
import munit.CatsEffectSuite
import org.http4s.Request as Http4sRequest
import org.http4s.Response as Http4sResponse
import org.http4s.implicits.uri

class FrontendTest extends CatsEffectSuite {
  test("can adapt single jrpc request") {
    val actual   = Frontend.adaptRequest(
      Http4sRequest[IO](uri = uri"/foo").withEntity("""{"id":1,"jsonrpc":"2.0","method":"method","params":null}""")
    )
    val expected = JsonRPCRequest(
      id = 1,
      jsonrpc = Some(
        value = "2.0"
      ),
      method = "method",
      params = Json.Null
    )
    assertIO(actual, Right(HttpRequest(uri = "/foo", body = expected)))
  }

}
