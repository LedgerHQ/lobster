package lobster.remotes

import cats.data.NonEmptyList
import cats.data.OptionT
import cats.effect.IO
import lobster.*
import lobster.Fixtures.HttpRemoteMock
import lobster.Fixtures.mkJrpcRequest
import lobster.Fixtures.mkJrpcResponse
import lobster.events.EventBus
import lobster.remotes.SwitchOnJrpcMethodTest.*
import munit.CatsEffectSuite

class SwitchOnJrpcMethodTest extends CatsEffectSuite {

  def normalize(remote: Remote) = new Remote {
    override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
      remote(req).map(res =>
        res.body.attemptReshape(req.body.shape) match
          case Some(normalized) => res.copy(body = normalized)
          case None             => res
      )
    override def healthCheck: IO[Boolean] = IO.pure(true)
  }

  test("Switch the method to the correct remote") {

    val methodSwitcher = Switch.method(
      Map("method1" -> remote1, "method2" -> remote2),
      remote42
    )(using EventBus.noopPublish)

    for {
      _ <- assertIO(normalize(methodSwitcher)(mkRequest("method1")).value, Some(resp(1)))
      _ <- assertIO(normalize(methodSwitcher)(mkRequest("method2")).value, Some(resp(2)))
      _ <- assertIO(normalize(methodSwitcher)(mkRequest("method3")).value, Some(resp(42)))
    } yield ()
  }

  test("batch of heterogeneous methods are dispatched") {
    val methodSwitcher = remotes.Switch.method(
      Map("method1" -> remote1, "method2" -> remote2),
      remote42
    )(using EventBus.noopPublish)
    assertIO(
      methodSwitcher(
        HttpRequest(
          uri = "/",
          Bag.Multiple(NonEmptyList.of(mkJrpcRequest("method1"), mkJrpcRequest("method2"))),
          Map.empty
        )
      ).value,
      Some(
        HttpResponse(
          200,
          Bag.Multiple(
            NonEmptyList.of(
              mkJrpcResponse(RequestID.Num(1), 1),
              mkJrpcResponse(RequestID.Num(1), 2)
            )
          )
        )
      )
    )
  }
}

object SwitchOnJrpcMethodTest {
  def mkRemote(i: Int) = HttpRemoteMock(i, healthy = true)
  val remote1          = mkRemote(1)
  val remote2          = mkRemote(2)
  val remote42         = mkRemote(42)

  def resp(i: Int) = HttpResponse(200, Bag.Single(mkJrpcResponse(RequestID.Num(1), i)))

  def mkRequest(method: String) = {
    HttpRequest(
      uri = "uri",
      body = Bag.Single(mkJrpcRequest(method)),
      queryParams = Map.empty
    )
  }
}
