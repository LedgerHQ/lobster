package lobster

import cats.syntax.all.*
import io.circe.Json
import lobster.Fixtures.*
import lobster.events.EventBus
import munit.CatsEffectSuite

class SwitchTest extends CatsEffectSuite {
  test("Switch the method to the correct remote") {
    def mkRemote(i: Int) = RemoteMock(i, healthy = false)
    val methodSwitcher = Switch(
      Map(
        "method1" -> mkRemote(1),
        "method2" -> mkRemote(2)
      ),
      mkRemote(42)
    )(using EventBus.noopPublish)

    def mkRequest(method: String) =
      HttpRequest(
        uri = "uri",
        body = JrpcRequest(id = 1, jsonrpc = "jsonrpc".some, method = method, params = Json.Null).pure
      )
    for {
      _ <- assertIO(methodSwitcher(mkRequest("method1")), R(1))
      _ <- assertIO(methodSwitcher(mkRequest("method2")), R(2))
      _ <- assertIO(methodSwitcher(mkRequest("method3")), R(42))
    } yield ()
  }

  test("batch of heterogeneous methods") {
    fail("todo")
  }
}
