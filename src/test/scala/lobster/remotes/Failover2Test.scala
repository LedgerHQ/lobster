package lobster.remotes

import cats.data.NonEmptyList
import cats.effect.IO
import io.circe.syntax.*
import lobster.*
import lobster.Fixtures.*
import lobster.remotes.FailoverTest.*
import org.http4s.*
import scala.collection.immutable.HashSet

class Failover2Test extends munit.CatsEffectSuite {
  private val secondaryRemote = RemoteMock(2, healthy = true)

  test("when primary is healthy but response is in error") {
    val primaryRemote = ErrorRemoteMock(1, healthy = true)
    val remote        = RemoteClient(
      Failover2(
        primary = primaryRemote,
        secondary = secondaryRemote
      )
    )

    remote.process(someRequest).flatMap { res =>
      IO(
        assertEquals(
          res,
          Some(CompletedResponse.simpleMockWithID(someJrpcRequest.id, 2))
        )
      )
    }
  }

  test("batched requests when primary is healthy but some responses are in error") {
    val primaryRemote = SemiErrorRemoteMock(1, healthy = true)
    val remote        = RemoteClient(
      Failover2(
        primary = primaryRemote,
        secondary = secondaryRemote
      )
    )

    val request = someRequest.copy(body =
      RequestBody.multiple(
        NonEmptyList.of(
          mkJrpcRequest("method1", id = 1),
          mkJrpcRequest("method2", id = 2),
          mkJrpcRequest("method1", id = 3),
          mkJrpcRequest("method2", id = 4)
        )
      )
    )

    val expected = Some(
      CompletedResponse(
        Status.Ok,
        HashSet(
          WireResponse(RequestID.Num(1), Some(1.asJson), None),
          WireResponse(RequestID.Num(2), Some(2.asJson), None),
          WireResponse(RequestID.Num(3), Some(1.asJson), None),
          WireResponse(RequestID.Num(4), Some(2.asJson), None)
        )
      )
    )

    remote.process(request).flatMap(obtained => IO(assertEquals(obtained, expected)))
  }

}
