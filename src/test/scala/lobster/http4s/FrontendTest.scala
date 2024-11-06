package lobster.http4s

import cats.effect.IO
import lobster.Fixtures
import munit.CatsEffectSuite
import org.http4s.Request
import org.http4s.Response

class FrontendTest extends CatsEffectSuite {
  test("can adapt single jrpc request") {
    val remote   = Fixtures.RemoteMock(1, true)
    val expected = Fixtures.R(1)
    val response = Frontend.adapt(using remote)(
      Request[IO]().withEntity("""{"id":1,"jsonrpc":"2.0","method":"method","params":null}"""")
    )
    assertIO(response.map(_.body), Response[IO](status = org.http4s.Status.Ok).withEntity("A"))
  }
}
