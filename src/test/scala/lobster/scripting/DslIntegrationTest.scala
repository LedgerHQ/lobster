package lobster.scripting
import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.Fixtures.*
import lobster.circe.given
import lobster.events.EventBus
import lobster.scripting.dsl.*
import munit.TestOptions
import org.http4s.HttpRoutes
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.circe.*
import org.http4s.circe.CirceEntityCodec.circeEntityDecoder
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.otel4s.metrics.Meter

class DslIntegrationTest extends munit.CatsEffectSuite {
  val fakeNodePort = 7777
  val fakeNodeUrl  = s"http://localhost:$fakeNodePort"

  val interpreterIO: IO[RemoteInterpreter] =
    EmberClientBuilder.default[IO].build.use(cli => Http4sInterpreter(Meter.noop, cli, EventBus.noopPublish).pure[IO])

  val validRequest = someRequest

  val simpleEndpoint = endpoint("faketh", fakeNodeUrl)
  test("simple endpoint", simpleEndpoint) { remote =>
    for
      validResponse <- remote(validRequest)
      _             <- OptionT.liftF(validResponse.body.compile.drain.attempt.void)
      _ = assertEquals(validResponse.asInstanceOf[HttpResponse].statusCode, 200)

      invalidResponse <- remote(funkyRequest)
      _               <- OptionT.liftF(invalidResponse.body.compile.drain.attempt.void)
      _ = assertEquals(invalidResponse.asInstanceOf[HttpResponse].statusCode, Status.ServiceUnavailable.code)
    yield ()
  }

  val funkyRequest = validRequest.copy(body = Bag.Single(someJrpcRequest.copy(method = "funky method")))

  test("method rewrite", simpleEndpoint.rewrite("funky method" -> "method")) { remote =>
    for
      response <- remote(funkyRequest)
      _        <- OptionT.liftF(response.body.compile.drain.attempt.void)
      _ = assertEquals(response.asInstanceOf[HttpResponse].statusCode, 200)
    yield ()
  }

  def test(name: String | TestOptions, desc: RemoteDesc)(testBody: Remote => OptionT[IO, Unit]): Unit = {
    val testIO = (for {
      // start the fake node
      _ <- Fixtures.serve(fakeNode, fakeNodePort)

      // create the proxy
      interpreter <- interpreterIO.toResource
      remote      <- interpreter.runA(desc)

      // actual testing
      _ <- testBody(remote).value.toResource

    } yield ()).use_

    name match
      case name: String      => test(name)(testIO)
      case name: TestOptions => test(name)(testIO)
  }

  def fakeNode = {
    val remoteResponse = Bag.Single(JrpcResponse(RequestID.Num(1), Some("42".asJson), None))

    // the fake node returns a 503 error if the method is not "method"
    def logic(jrpcRequests: Bag[JrpcRequest]) =
      IO.println(s"➡ $jrpcRequests") *>
        (jrpcRequests match
          case Bag.Single(rpc) =>
            if rpc.method == "method" then
              IO.pure(Http4sResponse[IO](status = Status.Ok).withEntity(remoteResponse.asJson))
            else IO.pure(Http4sResponse[IO](status = Status.ServiceUnavailable))
          case _ => IO.pure(Http4sResponse[IO](status = Status.BadRequest))
        )

    HttpRoutes.of[IO]:
      case r => r.decode[Bag[JrpcRequest]](logic).flatTap(r => IO(println(s"⬅ $r")))
  }
}
