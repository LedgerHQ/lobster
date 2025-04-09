package lobster.pillars

import cats.effect.IO
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.http4s.EntityDecoders.given
import lobster.http4s.EntityEncoders.given
import lobster.pillars.dsl.*
import org.http4s.HttpRoutes
import org.http4s.Method
import org.http4s.Request
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.implicits.uri
import scala.concurrent.duration.*

// They do run with sbt cli, but within intellij they fail with due to env variables in quickrun.yaml
// One fix can be to add the env variables in the run configuration in intellij
// Another fix can be to make a second configuration test without any environment variables
class IntegrationTest extends munit.CatsEffectSuite {
  private val resultOk     = Some("ok".asJson)
  private val resultKo     = Some(JrpcError(-32603, "Internal error", None))
  private val fakeNodePort = 7777
  private val proxy =
    RemoteDesc.Endpoint("localhost", s"http://localhost:$fakeNodePort", None, HealthCheckDesc.AlwaysEnabled)

  def retry[A](io: IO[A], n: Int): IO[A] =
    io.handleErrorWith { e =>
      if n > 0 then IO.println(s"Retrying $n") *> retry(io, n - 1).delayBy(500.millis)
      else IO.raiseError(e)
    }

  private val setup = for {
    _   <- Fixtures.serve(fakeNode, fakeNodePort)
    h   <- quickPillarsAppIO(proxy).background
    cli <- EmberClientBuilder.default[IO].build
    check = cli.get(s"http://localhost:18082/admin/probes/health")(r =>
      if r.status.isSuccess then IO.println("Pillars ✅") else IO.raiseError(new Exception("not healthy"))
    )
    _ <- retry(check, 10).toResource
  } yield cli

  test("when the remote returns 200") {
    setup.use: pillarsClient =>
      val ok = Fixtures.someJrpcRequest.copy(params = Array(200).asJson.some)
      val r  = Request[IO](uri = uri"http://localhost:8082", method = Method.POST).withEntity(Bag.Single(ok))
      for _ <- pillarsClient.run(r).use { response =>
          response
            .attemptAs[Bag[JrpcResponse]]
            .map(assertEquals(_, Bag.Single(JrpcResponse(RequestID.Num(1), resultOk, None))))
            .leftMap(e => fail(e.toString))
            .value
        }
      yield ()
  }

  test("when the remote returns 400 (with a jrpc body)") {
    setup.use: pillarsClient =>
      val ok = Fixtures.someJrpcRequest.copy(params = Array(400).asJson.some)
      val r  = Request[IO](uri = uri"http://localhost:8082", method = Method.POST).withEntity(Bag.Single(ok))
      for _ <- pillarsClient.run(r).use { response =>
          response
            .attemptAs[Bag[JrpcResponse]]
            .map(assertEquals(_, Bag.Single(JrpcResponse(RequestID.Num(1), None, resultKo))))
            .leftMap(e => fail(e.toString))
            .value
        }
      yield ()
  }

  test("when the remote returns 500 (with a jrpc body)") {
    setup.use: pillarsClient =>
      val ok = Fixtures.someJrpcRequest.copy(params = Array(500).asJson.some)
      val r  = Request[IO](uri = uri"http://localhost:8082", method = Method.POST).withEntity(Bag.Single(ok))
      for _ <- pillarsClient.run(r).use { response =>
          response
            .attemptAs[Bag[JrpcResponse]]
            .map(assertEquals(_, Bag.Single(JrpcResponse(RequestID.Num(1), None, resultKo))))
            .leftMap(e => fail(e.toString))
            .value
        }
      yield ()
  }

  private def fakeNode = {
    // the fake node returns a response with status taken from parameters
    def logic(jrpcRequests: Bag[JrpcRequest]) =
      IO.println(s"➡ $jrpcRequests") *>
        (jrpcRequests match
          case Bag.Single(jrpcRequest) =>
            val id = jrpcRequest.id
            val status: Status = jrpcRequest.params
              .flatMap(
                _.asArray
                  .flatMap(_.head.asNumber)
                  .flatMap(_.toInt)
                  .flatMap(i => Status.fromInt(i).toOption)
              )
              .getOrElse(Status.BadRequest)
            val template = JrpcResponse(id, None, None)
            val response =
              if status.isSuccess then template.copy(result = resultOk) else template.copy(error = resultKo)
            Http4sResponse[IO](status = status).withEntity(Bag.Single(response)).pure
          case _ => IO.pure(Http4sResponse[IO](status = Status.BadRequest))
        )
    HttpRoutes.of[IO]:
      case r =>
        r.decode[Bag[JrpcRequest]](logic)
          .flatTap(r =>
            val body: IO[List[Byte]] = r.body.compile.toList
            // convert list of bytes to string
            body
              .flatTap(body =>
                val b = new String(body.toArray, "UTF-8")
                IO.println(s"⬅ $r, $b")
              )
              .void
          )
  }
}
