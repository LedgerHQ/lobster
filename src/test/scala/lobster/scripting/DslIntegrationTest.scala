package lobster.scripting
import cats.effect.IO
import cats.effect.kernel.Resource
import io.circe.syntax.*
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import lobster.Fixtures.*
import lobster.circe.given
import lobster.desc.*
import lobster.scripting.dsl.*
import munit.TestOptions
import org.http4s.HttpRoutes
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.circe.*
import org.http4s.circe.CirceEntityCodec.circeEntityDecoder
import org.typelevel.otel4s.metrics.Meter

class DslIntegrationTest extends munit.CatsEffectSuite {
  private val portNumber: AtomicInteger = AtomicInteger(10_000)

  private val interpreter: RemoteInterpreter = Interpreter(Meter.noop)

  private val validRequest = someRequest

  private def assertStatus(result: RouteResult, status: Status) =
    result match
      case RouteResult.Found(res) => assertEquals(res.status, status)
      case RouteResult.NotFound   => fail(s"expected a $status response, got 404 Not Found")

  private def simpleEndpoint(portNumber: Int) = endpoint("faketh", s"http://localhost:$portNumber")
  test("simple endpoint", simpleEndpoint(portNumber.get), portNumber.getAndIncrement) { remote =>
    for
      validResponse <- remote(validRequest)
      _ = assertStatus(validResponse, Status.Ok)

      invalidResponse <- remote(funkyRequest)
      _ = assertStatus(invalidResponse, Status.ServiceUnavailable)
    yield ()
  }

  private val funkyRequest = validRequest.copy(body = RequestBody.single(someJrpcRequest.copy(method = "funky method")))

  test(
    "method rewrite",
    simpleEndpoint(portNumber.get).rewrite("funky method" -> "method"),
    portNumber.getAndIncrement
  ) { remote =>
    for
      response <- remote(funkyRequest)
      _ = assertStatus(response, Status.Ok)
    yield ()
  }

  private def test(name: String | TestOptions, desc: RemoteDesc, fakeNodePort: Int)(
      testBody: Remote => Resource[IO, Unit]
  ): Unit = {
    val body = for {
      // start the fake node
      _ <- Fixtures.serve(fakeNode, fakeNodePort)

      // create the proxy
      remote <- interpreter.runA(desc)

      // actual testing
      _ <- testBody(remote)

    } yield ()

    name match
      case name: String      => test(name)(body)
      case name: TestOptions => test(name)(body)
  }

  private def fakeNode = {
    val remoteResponse = List(WireResponse(RequestID.Num(1), Some("42".asJson), None))

    // the fake node returns a 503 error if the method is not "method"
    def logic(body: RequestBody) =
      IO.println(s"➡ $body") *>
        (if body.values.size == 1 then
           if body.values.head.method == "method" then
             IO.pure(Http4sResponse[IO](status = Status.Ok).withEntity(remoteResponse.asJson))
           else IO.pure(Http4sResponse[IO](status = Status.ServiceUnavailable))
         else IO.pure(Http4sResponse[IO](status = Status.BadRequest)))

    given ParserMode = ParserMode.Strict
    HttpRoutes.of[IO]:
      case r => r.decode[RequestBody](logic).flatTap(r => IO(println(s"⬅ $r")))
  }
}
