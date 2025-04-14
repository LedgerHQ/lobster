package lobster.remotes

import cats.syntax.all.*
import lobster.*
import lobster.Fixtures.*
import lobster.remotes.SwitchOnQueryParamTest.*
import munit.CatsEffectSuite

class SwitchOnQueryParamTest extends CatsEffectSuite {
  val remote1 = HttpRemoteMock(1, false)
  val remote2 = HttpRemoteMock(2, false)

  val remote = RemoteClient(
    Switch.queryParam(("mevProtected", "true"), remote1, remote2)
  )

  test("Switch to the correct remote") {
    for {
      _ <- assertIO(
        remote.process(mkRequest("mevProtected" -> "true")),
        CompiledResponse.simpleMock(1).some
      )
      _ <- assertIO(
        remote.process(mkRequest("mevProtected" -> "false")),
        CompiledResponse.simpleMock(2).some
      )
      _ <- assertIO(
        remote.process(mkRequest("raclette" -> "true")),
        CompiledResponse.simpleMock(2).some
      )
    } yield ()
  }

}

object SwitchOnQueryParamTest {

  val jrpcRequest = WireRequest(id = RequestID.Num(1), method = "metheod", params = None)

  def mkRequest(params: (String, String)*) = {
    HttpRequest(
      uri = "uri",
      body = Bag.Single(jrpcRequest),
      queryParams = Map(params*)
    )
  }
}
