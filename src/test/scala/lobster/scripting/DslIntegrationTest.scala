package lobster.scripting
import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import io.circe.syntax.*
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import lobster.Fixtures.*
import lobster.circe.given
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
  private val portNumber: AtomicInteger = AtomicInteger(10_000)

  private val interpreterIO: IO[RemoteInterpreter] =
    EmberClientBuilder.default[IO].build.use(cli => Http4sInterpreter(Meter.noop, cli).pure[IO])

  private val validRequest = someRequest

  private def simpleEndpoint(portNumber: Int) = endpoint("faketh", s"http://localhost:$portNumber")
  test("simple endpoint", simpleEndpoint(portNumber.get), portNumber.getAndIncrement) { remote =>
    for
      validResponse <- remote(validRequest)
      _             <- OptionT.liftF(validResponse.body.compile.drain.attempt.void)
      _ = assertEquals(validResponse.statusCode, 200)

      invalidResponse <- remote(funkyRequest)
      _               <- OptionT.liftF(invalidResponse.body.compile.drain.attempt.void)
      _ = assertEquals(invalidResponse.statusCode, Status.ServiceUnavailable.code)
    yield ()
  }

  private val funkyRequest = validRequest.copy(body = Bag.single(someJrpcRequest.copy(method = "funky method")))

  test(
    "method rewrite",
    simpleEndpoint(portNumber.get).rewrite("funky method" -> "method"),
    portNumber.getAndIncrement
  ) { remote =>
    for
      response <- remote(funkyRequest)
      _        <- OptionT.liftF(response.body.compile.drain.attempt.void)
      _ = assertEquals(response.statusCode, 200)
    yield ()
  }

  private def test(name: String | TestOptions, desc: RemoteDesc, fakeNodePort: Int)(
      testBody: Remote => OptionT[IO, Unit]
  ): Unit = {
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

  private def fakeNode = {
    val remoteResponse = Bag.single(WireResponse(RequestID.Num(1), Some("42".asJson), None))

    // the fake node returns a 503 error if the method is not "method"
    def logic(jrpcRequests: Bag[WireRequest]) =
      IO.println(s"➡ $jrpcRequests") *>
        (jrpcRequests match
          case Bag.single(rpc) =>
            if rpc.method == "method" then
              IO.pure(Http4sResponse[IO](status = Status.Ok).withEntity(remoteResponse.asJson))
            else IO.pure(Http4sResponse[IO](status = Status.ServiceUnavailable))
          case _ => IO.pure(Http4sResponse[IO](status = Status.BadRequest))
        )

    HttpRoutes.of[IO]:
      case r => r.decode[Bag[WireRequest]](logic).flatTap(r => IO(println(s"⬅ $r")))
  }
}
