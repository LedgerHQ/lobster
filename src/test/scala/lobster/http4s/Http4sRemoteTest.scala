package lobster.http4s

import cats.effect.IO
import cats.effect.ResourceIO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import lobster.*
import org.http4s.HttpRoutes
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.implicits.uri

class Http4sRemoteTest extends munit.CatsEffectSuite {

  def sut(server: HttpRoutes[IO]): ResourceIO[Option[HttpResponse]] = {
    for {
      _            <- Fixtures.serve(server, 9999)
      remoteClient <- EmberClientBuilder.default[IO].build
      remote = Http4sRemote(remoteClient, uri"http://localhost:9999", IO.pure(true), Http4sRemote.Instruments.noop)
      request = HttpRequest(
        "http://osef/node/btc",
        Bag.Single(WireRequest(RequestID.Num(1), "getblockcount", None)),
        Map.empty
      )
      response <- Resource.make(remote(request).value)(_.traverse_(_.body.compile.drain.attempt.void))
    } yield response
  }

  test("when remote returns 200") {
    sut(Http4sRemoteTest.okJrpc).use:
      case Some(HttpResponse(200, body)) =>
        body.compile.toList.flatMap { jrpcs =>
          IO {
            assert(jrpcs.nonEmpty, fail("expected a non-empty response"))
            assert(jrpcs.forall(_.wire.result.get.as[Int].isRight), body)
            assertEquals(jrpcs.head.wire.id, RequestID.Num(1))
          }
        }
      case _ => fail("expected a 200 response")
  }

  test("when remote returns 404") {
    sut(Http4sRemoteTest.notFoundRoute).use:
      case Some(HttpResponse(status, _)) =>
        IO {
          assertEquals(Status.fromInt(status), Right(Status.NotFound))
        }
      case _ => fail("expected a 404 response")
  }

  test("when remote returns 500") {
    sut(Http4sRemoteTest.internalServerErrorRoute).use:
      case Some(HttpResponse(status, _)) =>
        IO {
          assertEquals(Status.fromInt(status), Right(Status.InternalServerError))
        }
      case _ => fail("expected a 500 response")
  }
}

object Http4sRemoteTest {

  def okJrpc: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.Ok).withEntity("""[{"jsonrpc":"2.0","id":1,"result":42}]"""))
  }

  def notFoundRoute: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.NotFound))
  }

  def internalServerErrorRoute: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.InternalServerError))
  }
}
