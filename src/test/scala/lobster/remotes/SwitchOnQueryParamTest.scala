package lobster.remotes

import lobster.*
import lobster.Fixtures.*
import lobster.events.EventBus
import lobster.remotes.SwitchOnQueryParamTest.*
import munit.CatsEffectSuite

class SwitchOnQueryParamTest extends CatsEffectSuite {
  test("Switch to the correct remote") {

    val methodSwitcher =
      Switch.queryParam(("mevProtected", "true"), remote1, remote2)(using EventBus.noopPublish)

    for {
      _ <- assertIO(
        methodSwitcher(mkRequest("mevProtected" -> "true")).value,
        Some(resp200(mkJrpcResponse(RequestID.Num(1), 1)))
      )
      _ <- assertIO(
        methodSwitcher(mkRequest("mevProtected" -> "false")).value,
        Some(resp200(mkJrpcResponse(RequestID.Num(1), 2)))
      )
      _ <- assertIO(
        methodSwitcher(mkRequest("raclette" -> "true")).value,
        Some(resp200(mkJrpcResponse(RequestID.Num(1), 2)))
      )
    } yield ()
  }

}

object SwitchOnQueryParamTest {
  def mkRemote(i: Int) = HttpRemoteMock(i, healthy = false)
  val remote1          = mkRemote(1)
  val remote2          = mkRemote(2)
  val remote42         = mkRemote(42)

  val jrpcRequest = JrpcRequest(id = RequestID.Num(1), method = "metheod", params = None)

  def mkRequest(params: (String, String)*) = {
    HttpRequest(
      uri = "uri",
      body = Bag.Single(jrpcRequest),
      queryParams = Map(params*)
    )
  }
}
