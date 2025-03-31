package lobster.remotes

import cats.syntax.all.*
import lobster.*
import lobster.Fixtures.HttpRemoteMock
import lobster.Fixtures.mkJrpcRequest
import lobster.Fixtures.mkJrpcResponse
import lobster.events.EventBus
import lobster.remotes.SwitchOnJrpcMethodTest.*
import munit.CatsEffectSuite

class SwitchOnJrpcMethodTest extends CatsEffectSuite {
  test("Switch the method to the correct remote") {

    val methodSwitcher = Switch.method(
      Map("method1" -> remote1, "method2" -> remote2),
      remote42
    )(using EventBus.noopPublish)

    for {
      _ <- assertIO(methodSwitcher(mkRequest("method1")), resp(1))
      _ <- assertIO(methodSwitcher(mkRequest("method2")), resp(2))
      _ <- assertIO(methodSwitcher(mkRequest("method3")), resp(42))
    } yield ()
  }

  test("batch of heterogeneous methods are dispatched") {
    val methodSwitcher = remotes.Switch.method(
      Map("method1" -> remote1, "method2" -> remote2),
      remote42
    )(using EventBus.noopPublish)
    assertIO(
      methodSwitcher(HttpRequest(uri = "/", List(mkJrpcRequest("method1"), mkJrpcRequest("method2")), Map.empty)),
      HttpResponse(200, List(mkJrpcResponse(1, 1), mkJrpcResponse(1, 2)))
    )
  }
}

object SwitchOnJrpcMethodTest {
  def mkRemote(i: Int) = HttpRemoteMock(i, healthy = true)
  val remote1          = mkRemote(1)
  val remote2          = mkRemote(2)
  val remote42         = mkRemote(42)

  def resp(i: Int) = HttpResponse(200, mkJrpcResponse(1, i).pure[List])

  def mkRequest(method: String) = {
    HttpRequest(
      uri = "uri",
      body = mkJrpcRequest(method).pure,
      queryParams = Map.empty
    )
  }
}
