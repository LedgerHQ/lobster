package lobster.remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.syntax.all.*
import lobster.*
import lobster.Fixtures.HttpRemoteMock
import lobster.Fixtures.mkJrpcRequest
import lobster.Fixtures.mkJrpcResponse
import lobster.events.Event
import lobster.events.EventBus
import munit.CatsEffectSuite
import scala.collection.immutable.HashSet

class SwitchOnJrpcMethodTest extends CatsEffectSuite {

  given (Event => IO[Unit]) = EventBus.noopPublish

  val remote1  = HttpRemoteMock(1, healthy = true)
  val remote2  = HttpRemoteMock(2, healthy = true)
  val remote42 = HttpRemoteMock(42, healthy = true)

  val remote = RemoteClient(
    Switch.method(
      Map("method1" -> remote1, "method2" -> remote2),
      remote42
    )
  )

  def mkRequest(method: String) = {
    HttpRequest(
      uri = "/",
      body = Bag.Single(mkJrpcRequest(method)),
      queryParams = Map.empty
    )
  }

  test("Switch the method to the correct remote") {

    val R1  = CompiledResponse.simpleMock(1).some
    val R2  = CompiledResponse.simpleMock(2).some
    val R42 = CompiledResponse.simpleMock(42).some

    for {
      _ <- assertIO(remote.process(mkRequest("method1")), R1)
      _ <- assertIO(remote.process(mkRequest("method2")), R2)
      _ <- assertIO(remote.process(mkRequest("method3")), R42)
    } yield ()
  }

  test("batch of heterogeneous methods are dispatched") {

    val request =
      HttpRequest(
        uri = "/",
        Bag.Multiple(NonEmptyList.of(mkJrpcRequest("method1", id = 1), mkJrpcRequest("method2", id = 2))),
        Map.empty
      )

    val expected = Some(
      CompiledResponse(
        status = 200,
        body = HashSet(
          mkJrpcResponse(RequestID.Num(1), 1),
          mkJrpcResponse(RequestID.Num(2), 2)
        )
      )
    )

    remote.process(request).flatMap { obtained =>
      IO(assertEquals(obtained, expected))
    }
  }
}
