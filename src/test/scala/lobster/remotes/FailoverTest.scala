// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import lobster.*
import lobster.Fixtures.*
import lobster.remotes.FailoverTest.*
import org.http4s.*
import scala.collection.immutable.HashSet

class FailoverTest extends munit.CatsEffectSuite {
  private val secondaryRemote = RemoteMock(2, healthy = true)

  test("when primary is healthy but response is in error") {
    val primaryRemote = ErrorRemoteMock(1, healthy = true)
    val remote        = RemoteClient(
      Failover(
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
      Failover(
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

    remote
      .process(request)
      .flatMap(obtained => IO(assertEquals(obtained, expected)))
  }

}

object FailoverTest:

  def jrpcError(data: Json): Option[JrpcError] =
    JrpcError(1, "fake", data.some).some

  case class ErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    val uri: Uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / i, Query.empty)
    override def apply(req: HttpRequest): IO[RouteResult] =
      val wire = WireResponse(RequestID.Num(i), None, jrpcError(Json.Null))
      val body = Stream(LazyResponse.fromWireResponse[IO](wire))
      IO.pure(RouteResult.Found(HttpResponse(Status.Ok, body)))

    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class SemiErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    val uri: Uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / i, Query.empty)

    override def apply(req: HttpRequest): IO[RouteResult] =
      val wires = req.body.toList.map { req =>
        req.id match
          case RequestID.Num(id) if id % 2 == 0 =>
            WireResponse(req.id, None, jrpcError(Json.Null))
          case _ =>
            WireResponse(req.id, Some(i.asJson), None) // jrpcError(Json.Null))
      }

      val body = Stream.emits(wires).map(LazyResponse.fromWireResponse[IO])
      IO.pure(RouteResult.Found(HttpResponse(Status.Ok, body)))

    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class EmptyResultErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    val uri: Uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / i, Query.empty)

    override def apply(req: HttpRequest): IO[RouteResult] =
      IO.delay(println(s"$this got request with body: ${req.body}")) *> {
        val wires = req.body.toList.map { req =>
          req.id match
            case RequestID.Num(id) if id % 2 == 1 =>
              WireResponse(req.id, None, jrpcError(Json.Null))
            case _ =>
              WireResponse(req.id, Some(s"remote $i".asJson), None)
        }

        val body = Stream.emits(wires).map(LazyResponse.fromWireResponse[IO])

        IO.pure(RouteResult.Found(HttpResponse(Status.Ok, body)))
      }

    override def healthCheck: IO[Boolean] = IO.pure(healthy)
