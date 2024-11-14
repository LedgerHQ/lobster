package lobster

import cats.syntax.all.*
import io.circe.Json
import lobster.Fixtures.*
import lobster.SwitchTest.mkJrpcRequest
import lobster.SwitchTest.mkRequest
import lobster.SwitchTest.remote1
import lobster.SwitchTest.remote2
import lobster.SwitchTest.remote42
import lobster.events.EventBus
import munit.CatsEffectSuite

class SwitchTest extends CatsEffectSuite {
  test("Switch the method to the correct remote") {

    val methodSwitcher = Switch(
      Map("method1" -> remote1, "method2" -> remote2),
      remote42
    )(using EventBus.noopPublish)

    for {
      _ <- assertIO(methodSwitcher(mkRequest("method1")), R(1))
      _ <- assertIO(methodSwitcher(mkRequest("method2")), R(2))
      _ <- assertIO(methodSwitcher(mkRequest("method3")), R(42))
    } yield ()
  }

  // this behavior can change, so that the methodSwitcher will dispatch on several remotes and reaggregate the results
  // at the time of writing this, this is unnecessary complexity
  test("batch of heterogeneous methods are not dispatched") {
    val methodSwitcher = Switch(
      Map("method1" -> remote1, "method2" -> remote2),
      remote42
    )(using EventBus.noopPublish)
    assertIO(
      methodSwitcher(HttpRequest(uri = "/", List(mkJrpcRequest("method1"), mkJrpcRequest("method2")), Map.empty)),
      R(42),
      "The switcher doesn't know how to dispatch on several remotes"
    )

  }
}

object SwitchTest {
  def mkRemote(i: Int) = RemoteMock(i, healthy = false)
  val remote1          = mkRemote(1)
  val remote2          = mkRemote(2)
  val remote42         = mkRemote(42)

  def mkJrpcRequest(method: String) = JrpcRequest(id = 1, method = method, params = Json.Null)
  def mkRequest(method: String) = {
    HttpRequest(
      uri = "uri",
      body = mkJrpcRequest(method).pure,
      queryParams = Map.empty
    )
  }
}
