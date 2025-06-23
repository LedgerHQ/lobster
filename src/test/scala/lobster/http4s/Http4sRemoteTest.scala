package lobster.http4s

import cats.effect.IO
import cats.effect.ResourceIO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import org.http4s.HttpRoutes
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.Uri
import org.http4s.ember.client.EmberClientBuilder

class Http4sRemoteTest extends munit.CatsEffectSuite {
  private val portNumber: AtomicInteger = AtomicInteger(10_200)

  def sut(server: HttpRoutes[IO]): ResourceIO[Option[HttpResponse]] = {
    val port = portNumber.getAndIncrement()
    for {
      _            <- Fixtures.serve(server, port)
      remoteClient <- EmberClientBuilder.default[IO].build
      remote = Http4sRemote(remoteClient, Uri.unsafeFromString(s"http://localhost:$port"), IO.pure(true))
      request = HttpRequest(
        "http://osef/node/btc",
        Bag.single(WireRequest(RequestID.Num(1), "getblockcount", None)),
        Map.empty
      )
      response <- Resource.make(remote(request).value)(_.traverse_(_.body.compile.drain.attempt.void))
    } yield response
  }

  test("when remote returns 200") {
    sut(Http4sRemoteTest.okJrpc).use:
      case Some(HttpResponse(_, 200, body)) =>
        body.compile.toList.flatMap { jrpcs =>
          IO {
            assert(jrpcs.nonEmpty, fail("expected a non-empty response"))
            assert(jrpcs.forall(_.result.get.as[Int].isRight), body)
            assertEquals(jrpcs.head.id, RequestID.Num(1))
          }
        }
      case _ => fail("expected a 200 response")
  }

  test("when remote returns 404") {
    sut(Http4sRemoteTest.notFoundRoute).use:
      case Some(HttpResponse(_, status, _)) =>
        IO {
          assertEquals(Status.fromInt(status), Right(Status.NotFound))
        }
      case _ => fail("expected a 404 response")
  }

  test("when remote returns 500") {
    sut(Http4sRemoteTest.internalServerErrorRoute).use:
      case Some(HttpResponse(_, status, _)) =>
        IO {
          assertEquals(Status.fromInt(status), Right(Status.InternalServerError))
        }
      case _ => fail("expected a 500 response")
  }
}

object Http4sRemoteTest {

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
