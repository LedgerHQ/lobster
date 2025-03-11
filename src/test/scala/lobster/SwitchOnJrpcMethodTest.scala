package lobster

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import lobster.SwitchOnJrpcMethodTest.*
import lobster.events.EventBus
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
    val methodSwitcher = Switch.method(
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
  case class HttpRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[HttpResponse] =
      IO.pure(HttpResponse(200, req.body.map(r => mkJrpcResponse(r.id, i))))

    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  def mkRemote(i: Int) = HttpRemoteMock(i, healthy = true)
  val remote1          = mkRemote(1)
  val remote2          = mkRemote(2)
  val remote42         = mkRemote(42)

  def resp(i: Int) = HttpResponse(200, mkJrpcResponse(1, i).pure[List])

  def mkJrpcResponse(id: Int, i: Int) = JrpcResponse(id = id, result = i.asJson.some, error = None)
  def mkJrpcRequest(method: String)   = JrpcRequest(id = 1, method = method, params = Json.Null)
  def mkRequest(method: String) = {
    HttpRequest(
      uri = "uri",
      body = mkJrpcRequest(method).pure,
      queryParams = Map.empty
    )
  }
}
