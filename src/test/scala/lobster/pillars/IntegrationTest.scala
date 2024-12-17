package lobster.pillars

import cats.effect.IO
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.pillars.dsl.*
import org.http4s.HttpRoutes
import org.http4s.Method
import org.http4s.Request
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.implicits.uri
import lobster.http4s.EntityDecoders.given
import lobster.http4s.EntityEncoders.given

import scala.concurrent.duration.*

class IntegrationTest extends munit.CatsEffectSuite {
  test("integration test") {
    val fakeNodePort = 7777
    val proxy        = RemoteDesc.Endpoint(s"http://localhost:$fakeNodePort", "")
    def retry[A](io: IO[A], n: Int): IO[A] =
      io.handleErrorWith { e =>
        if n > 0 then IO.println(s"Retrying $n") *> retry(io, n - 1).delayBy(500.millis)
        else IO.raiseError(e)
      }
    val setup = for {
      _    <- Fixtures.serve(fakeNode, fakeNodePort)
      h    <- quickPillarsAppIO(proxy).background
      cli  <- EmberClientBuilder.default[IO].build
      check = cli.get(s"http://localhost:18082/admin/probes/health")(r => if r.status.isSuccess then IO.println("Pillars ✅") else IO.raiseError(new Exception("not healthy")))
      _    <- retry(check, 10).toResource
    } yield cli

    setup.use: pillarsClient =>
      val r = Request[IO](uri = uri"http://localhost:8082", method = Method.POST).withEntity(List(Fixtures.someJrpcRequest))
      for
        _ <- pillarsClient.run(r).use { response =>
          IO.println(response)
        }
      yield ()

  }

  def fakeNode = {
    val remoteResponse = List(JrpcResponse(1, Some("42".asJson), None))

    // the fake node returns a response with status taken from parameters
    def logic(jrpcRequests: List[JrpcRequest]) =
      IO.println(s"➡ $jrpcRequests") *>
        (jrpcRequests match
          case jrpcRequest :: Nil =>
            val status: Status = jrpcRequest.params.asArray
              .flatMap(_.head.asNumber)
              .flatMap(_.toInt)
              .flatMap(i => Status.fromInt(i).toOption)
              .getOrElse(Status.BadRequest)
            Http4sResponse[IO](status = status).pure
          case _                  => IO.pure(Http4sResponse[IO](status = Status.BadRequest))
        )
    HttpRoutes.of[IO]:
      case r => r.decode[BatchedJrpcRequest](logic).flatTap(r => IO(println(s"⬅ $r")))
  }
}
