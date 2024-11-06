package lobster.http4s

import cats.effect.IO
import cats.effect.ResourceIO
import cats.syntax.all.*
import com.comcast.ip4s.Port
import com.comcast.ip4s.host
import io.circe.Json
import lobster.*
import lobster.Response as LobsterResponse
import org.http4s.HttpRoutes
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.implicits.uri
import org.http4s.server.Router
import org.http4s.server.Server

class Http4SRemoteTest extends munit.CatsEffectSuite {

  def sut(server: HttpRoutes[IO]): ResourceIO[LobsterResponse] = {
    for {
      _            <- Http4SRemoteTest.serve(server, 8888)
      remoteClient <- EmberClientBuilder.default[IO].build
      remote  = Http4sRemote.builder(remoteClient, uri"http://localhost:8888")
      request = HttpRequest("http://osef/node/btc", JrpcRequest(1, "1.0".some, "getblockcount", Json.Null).pure)
      response <- remote(request).toResource
    } yield response
  }

  test("when remote returns 200") {
    sut(Http4SRemoteTest.okJrpc).use:
      case HttpResponse(200, body) =>
        IO {
          assert(body.result.get.as[Int].isRight, body)
          assertEquals(body.id, 1)
        }
      case _ => fail("expected a 200 response")
  }

  test("when remote returns 404") {
    sut(Http4SRemoteTest.notFoundRoute).use:
      case Http4sError(response) =>
        IO {
          assertEquals(response.status, Status.NotFound)
        }
      case _ => fail("expected a 404 response")
  }

  test("when remote returns 500") {
    sut(Http4SRemoteTest.internalServerErrorRoute).use:
      case Http4sError(response) =>
        IO {
          assertEquals(response.status, Status.InternalServerError)
        }
      case _ => fail("expected a 500 response")
  }
}

object Http4SRemoteTest {
  def serve(routes: HttpRoutes[IO], port: Int): ResourceIO[Server] = {
    EmberServerBuilder
      .default[IO]
      .withHost(host"0.0.0.0")
      .withPort(Port.fromInt(port).get)
      .withHttpApp(Router("/" -> routes).orNotFound)
      .build
  }

  def okJrpc: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.Ok).withEntity("""{"jsonrpc":"2.0","id":1,"result":42}"""))
  }

  def notFoundRoute: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.NotFound))
  }

  def internalServerErrorRoute: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.InternalServerError))
  }
}
