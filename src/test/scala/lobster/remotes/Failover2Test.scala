package lobster.remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import lobster.*
import lobster.Fixtures.*
import lobster.remotes.Failover2Test.*
import org.http4s.*
import scala.collection.immutable.HashSet

class Failover2Test extends munit.CatsEffectSuite {
  private val secondaryRemote = RemoteMock(2, healthy = true)

  test("when primary is healthy but response is in error") {
    val primaryRemote = ErrorRemoteMock(1, healthy = true)
    val remote = RemoteClient(
      Failover2(
        primary = primaryRemote,
        secondary = secondaryRemote,
        _.error.isDefined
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
    val remote = RemoteClient(
      Failover2(
        primary = primaryRemote,
        secondary = secondaryRemote,
        _.error.isDefined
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

  test("batched requests when primary is healthy but some responses are in error 2") {
    val primaryRemote = EmptyResultErrorRemoteMock(1, healthy = true)
    val remote = RemoteClient(
      Failover2(
        primary = primaryRemote,
        secondary = secondaryRemote,
        _.result.isEmpty
      )
    )

    val request = someRequest.copy(body =
      RequestBody.multiple(
        NonEmptyList.of(
          mkJrpcRequest("method1", id = 1),
          mkJrpcRequest("method1", id = 2),
          mkJrpcRequest("method2", id = 3),
          mkJrpcRequest("method2", id = 4)
        )
      )
    )

    val expected = Some(
      CompletedResponse(
        Status.Ok,
        HashSet(
          WireResponse(RequestID.Num(1), Some("remote 1".asJson), jrpcError(1.asJson)),
          WireResponse(RequestID.Num(2), Some(2.asJson), None),
          WireResponse(RequestID.Num(3), Some("remote 1".asJson), jrpcError(1.asJson)),
          WireResponse(RequestID.Num(4), Some(2.asJson), None)
        )
      )
    )

    remote.process(request).flatMap(obtained => IO(assertEquals(obtained, expected)))
  }

}

object Failover2Test:

  def jrpcError(data: Json): Option[JrpcError] =
    JrpcError(1, "fake", data.some).some

  case class ErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    val uri: Uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / i, Query.empty)
    override def apply(req: HttpRequest): Resource[IO, RouteResult] =
      Resource.pure(
        RouteResult.Found(
          HttpResponse(
            Status.Ok,
            ResponseBody.Items(req.body.shape, Stream(WireResponse(RequestID.Num(i), None, jrpcError(Json.Null))))
          )
        )
      )

    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class SemiErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    val uri: Uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / i, Query.empty)

    override def apply(req: HttpRequest): Resource[IO, RouteResult] =
      val body = req.body.toList.map { req =>
        WireResponse(
          req.id,
          Some(i.asJson),
          req.id match
            case RequestID.Num(id) if id % 2 == 0 => jrpcError(Json.Null)
            case _ => None
        )
      }
      Resource.pure(
        RouteResult.Found(HttpResponse(Status.Ok, ResponseBody.Items(req.body.shape, Stream.emits(body.toList))))
      )

    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class EmptyResultErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    val uri: Uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / i, Query.empty)

    override def apply(req: HttpRequest): Resource[IO, RouteResult] =
      val body = req.body.toList.map { req =>
        WireResponse(
          req.id,
          req.id match
            case RequestID.Num(id) if id % 2 == 1 => Some(s"remote $i".asJson)
            case _ => None
          ,
          jrpcError(i.asJson)
        )
      }
      Resource.pure(
        RouteResult.Found(HttpResponse(Status.Ok, ResponseBody.Items(req.body.shape, Stream.emits(body.toList))))
      )

    override def healthCheck: IO[Boolean] = IO.pure(healthy)
