package lobster.remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.syntax.all.*
import lobster.*
import lobster.Fixtures.HttpRemoteMock
import lobster.Fixtures.mkJrpcRequest
import lobster.Fixtures.mkJrpcResponse
import munit.CatsEffectSuite
import scala.collection.immutable.HashSet

class SwitchOnJrpcMethodTest extends CatsEffectSuite {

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
      body = RequestBody.single(mkJrpcRequest(method)),
      queryParams = Map.empty
    )
  }

  test("Switch the method to the correct remote") {

    val R1  = CompletedResponse.simpleMock(1).some
    val R2  = CompletedResponse.simpleMock(2).some
    val R42 = CompletedResponse.simpleMock(42).some

    for {
      _ <- assertIO(remote.process(mkRequest("method1")), R1)
      _ <- assertIO(remote.process(mkRequest("method2")), R2)
      _ <- assertIO(remote.process(mkRequest("method3")), R42)
    } yield ()
  }

  test("batch of heterogeneous methods are dispatched") {

    val r1 = mkJrpcRequest("method1", id = 1)
    val r2 = mkJrpcRequest("method2", id = 2)

    val request =
      HttpRequest(
        uri = "/",
        RequestBody.multiple(NonEmptyList.of(r1, r2)),
        Map.empty
      )

    val expected = Some(
      CompletedResponse(
        status = 200,
        body = HashSet(
          mkJrpcResponse(r1, 1),
          mkJrpcResponse(r2, 2)
        )
      )
    )

    remote.process(request).flatMap { obtained =>
      IO(assertEquals(obtained, expected))
    }
  }
}
