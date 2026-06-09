// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.ResourceIO
import cats.effect.kernel.Resource
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import org.http4s.HttpRoutes
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.Uri
import org.http4s.ember.client.EmberClientBuilder

class HttpRemoteTest extends munit.CatsEffectSuite {
  private val portNumber: AtomicInteger = AtomicInteger(10_200)

  def sut(server: HttpRoutes[IO], version: Version = Version.V2): ResourceIO[Option[HttpResponse]] = {
    val port = portNumber.getAndIncrement()
    for {
      _            <- Fixtures.serve(server, port)
      remoteClient <- EmberClientBuilder.default[IO].build
      remote = HttpRemote(
        remoteClient,
        Uri.unsafeFromString(s"http://localhost:$port"),
        Check.always,
        version,
        name = "test"
      )
      request = HttpRequest(
        "http://osef/node/btc",
        RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("getblockcount"), None)),
        Map.empty
      )
      response <- Resource.eval(remote(request).flatMap:
        case RouteResult.Found(res, _) =>
          res.body.compile.toList.map(items => Some(HttpResponse(res.status, fs2.Stream.emits(items))))
        case RouteResult.NotFound     => IO.pure(None)
        case RouteResult.Exhausted(_) => IO.pure(None))
    } yield response
  }

  test("when remote returns 200") {
    sut(Http4sRemoteTest.okJrpc).use:
      case Some(HttpResponse(Status.Ok, body)) =>
        body.through(ResponseFrameTestSupport.toJson).compile.toList.flatMap { jsons =>
          IO {
            assert(jsons.nonEmpty, fail("expected a non-empty response"))
            assert(jsons.forall(_.hcursor.get[Int]("result").isRight), jsons)
            assertEquals(jsons.head.hcursor.get[Int]("id"), Right(1))
          }
        }
      case _ => fail("expected a 200 response")
  }

  test("when remote returns 404") {
    sut(Http4sRemoteTest.notFoundRoute).use:
      case Some(HttpResponse(Status.NotFound, _)) => IO.unit
      case _                                      => fail("expected a 404 response")
  }

  test("when remote returns 500") {
    sut(Http4sRemoteTest.internalServerErrorRoute).use:
      case Some(HttpResponse(Status.InternalServerError, _)) => IO.unit
      case _                                                 => fail("expected a 500 response")
  }

  test("when remote returns a JsonRPC V1 response") {
    sut(Http4sRemoteTest.okJrpcV1, Version.V1).use:
      case Some(HttpResponse(Status.Ok, body)) =>
        body.through(ResponseFrameTestSupport.toJson).compile.toList.flatMap { jsons =>
          IO {
            assert(jsons.nonEmpty, fail("expected a non-empty response"))
            assert(jsons.forall(_.hcursor.get[Int]("result").isRight), jsons)
            // V1 does not have a jsonrpc field but we patch bytes to inject "2.0" for compatibility
            assert(jsons.forall(_.hcursor.get[String]("jsonrpc").contains("2.0")), jsons)
            assertEquals(jsons.head.hcursor.get[Int]("id"), Right(1))
          }
        }
      case _ => fail("expected a 200 response with V1 format")
  }

}

object Http4sRemoteTest {

  def okJrpc: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.Ok).withEntity("""{"jsonrpc":"2.0","id":1,"result":42}"""))
  }

  def okJrpcV1: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.Ok).withEntity("""{"id":1,"result":42}"""))
  }

  def notFoundRoute: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.NotFound))
  }

  def internalServerErrorRoute: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.InternalServerError))
  }
}
