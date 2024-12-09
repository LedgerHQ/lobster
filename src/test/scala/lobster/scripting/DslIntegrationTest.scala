package lobster.scripting
import cats.effect.IO
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.Fixtures
import lobster.Fixtures.someJrpcRequest
import lobster.Fixtures.someRequest
import lobster.HttpResponse
import lobster.JrpcRequest
import lobster.JrpcResponse
import lobster.RemoteInterpreter
import lobster.events.EventBus
import lobster.http4s.Http4sError
import lobster.http4s.http4sInterpreter
import lobster.scripting.dsl.*
import org.http4s.HttpRoutes
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.circe.*
import org.http4s.circe.CirceEntityCodec.circeEntityDecoder
import org.http4s.ember.client.EmberClientBuilder
class DslIntegrationTest extends munit.CatsEffectSuite {
  val fakeNodePort = 7777
  val fakeNodeUrl  = s"http://localhost:$fakeNodePort"

  val interpreterIO: IO[RemoteInterpreter] = EmberClientBuilder.default[IO].build.use(cli => http4sInterpreter(cli, EventBus.noopPublish).pure[IO])

  val validRequest = someRequest
  val funkyRequest =
    val jrpcRequest = someJrpcRequest.copy(method = "funky method")
    HttpRequest(
      uri = "uri",
      body = jrpcRequest.pure,
      queryParams = Map.empty
    )

  test("simple endpoint") {
    (for {
      // start the fake node
      _ <- Fixtures.serve(fakeNode, fakeNodePort)

      // create the proxy
      interpreter <- interpreterIO.toResource
      proxy        = endpoint(fakeNodeUrl)
      remote      <- interpreter.runA(proxy)

      // call the proxy

      validResponse <- remote(validRequest).toResource
      _              = assertEquals(validResponse.asInstanceOf[HttpResponse].statusCode, 200)

      invalidResponse <- remote(funkyRequest).toResource
      _                = assertEquals(invalidResponse.asInstanceOf[Http4sError].originalResponse.status, Status.ServiceUnavailable)

    } yield ()).use_
  }

  test("method rewrite") {

    def rewriteTheFunk(req: HttpRequest): HttpRequest =
      val body = req.body.map(_.copy(method = "method"))
      req.copy(body = body)

    (for {
      // start the fake node
      _ <- Fixtures.serve(fakeNode, fakeNodePort)

      // create the proxy
      interpreter <- interpreterIO.toResource
      proxy        = endpoint(fakeNodeUrl).mapRequest(rewriteTheFunk)
      remote      <- interpreter.runA(proxy)

      // call the proxy
      response <- remote(funkyRequest).toResource

    } yield assertEquals(response.asInstanceOf[HttpResponse].statusCode, 200)).use_
  }

  def fakeNode = {
    val remoteResponse = List(JrpcResponse(1, Some("42".asJson), None))

    // the fake node returns a 503 error if the method is not "method"
    def logic(jrpcRequests: List[JrpcRequest]) =
      IO.println(s"➡ $jrpcRequests") *>
        (jrpcRequests match
          case jrpcRequest :: Nil =>
            if jrpcRequest.method == "method" then IO.pure(Http4sResponse[IO](status = Status.Ok).withEntity(remoteResponse.asJson))
            else IO.pure(Http4sResponse[IO](status = Status.ServiceUnavailable))
          case _                  => IO.pure(Http4sResponse[IO](status = Status.BadRequest))
        )

    HttpRoutes.of[IO]:
      case r => r.decode[BatchedJrpcRequest](logic).flatTap(r => IO(println(s"⬅ $r")))
  }
}
