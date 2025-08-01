package lobster.proxy

import cats.data.NonEmptyList
import cats.effect.IO
import cats.syntax.all.*
import com.comcast.ip4s.Port
import io.circe.syntax.*
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import lobster.circe.given
import lobster.desc.*
import org.http4s.Header
import org.http4s.HttpRoutes
import org.http4s.Method
import org.http4s.Request
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.Uri
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.ember.client.EmberClientBuilder
import scala.concurrent.duration.*

class ProxyIntegrationTest extends munit.CatsEffectSuite {
  private val portNumber: AtomicInteger = AtomicInteger(10_100)
  private val resultOk                  = Some("ok".asJson)
  private val resultKo                  = Some(JrpcError(-32603, "Internal error", None))
  private def proxy(portNumber: Int) =
    RemoteDesc.Endpoint(
      "localhost",
      s"http://localhost:$portNumber",
      None,
      None,
      HealthCheckDesc.AlwaysEnabled,
      Version.V2
    )

  def retry[A](io: IO[A], n: Int): IO[A] =
    io.handleErrorWith { e =>
      if n > 0 then IO.println(s"Retrying $n") *> retry(io, n - 1).delayBy(500.millis)
      else IO.raiseError(e)
    }

  private def setup = {
    val fakeNodePort = portNumber.getAndIncrement()
    val adminPort    = Port.fromInt(portNumber.getAndIncrement()).get
    val lobsterPort  = Port.fromInt(portNumber.getAndIncrement()).get
    for {
      _ <- Fixtures.serve(fakeNode, fakeNodePort)
      _ <- Lobster
        .of(
          LobsterDesc(
            remoteDesc = proxy(fakeNodePort),
            port = lobsterPort,
            adminPort = adminPort,
            telemetryEnabled = Telemetry.Enabled.No
          )
        )
        .background
      cli <- EmberClientBuilder.default[IO].build
      check = cli.get(s"http://localhost:$adminPort/admin/probes/health")(r =>
        if r.status.isSuccess then IO.println("Lobster ✅") else IO.raiseError(new Exception("not healthy"))
      )
      _ <- retry(check, 10).toResource
    } yield (cli, lobsterPort, fakeNodePort)
  }

  test("when the remote returns 200") {
    setup.use: (client, lobsterPort, _) =>
      val ok = Fixtures.someJrpcRequest.copy(params = Array(200).asJson.some)
      val r = Request[IO](uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"), method = Method.POST)
        .withEntity(RequestBody.single(ok))
      for _ <- client.run(r).use { response =>
          response
            .attemptAs[WireResponse]
            .map(assertEquals(_, WireResponse(RequestID.Num(1), resultOk, None)))
            .leftMap(e => fail(e.toString))
            .value
        }
      yield ()
  }

  test("when the remote returns 400 (with a jrpc body)") {
    setup.use: (client, lobsterPort, nodePort) =>
      val ok = Fixtures.someJrpcRequest.copy(params = Array(400).asJson.some)
      val r = Request[IO](uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"), method = Method.POST)
        .withEntity(RequestBody.single(ok))
      client.run(r).use { response =>
        response.headers.get[XBackendServer] match {
          case Some(value) =>
            assertEquals(
              value,
              NonEmptyList.of(XBackendServer(Uri.unsafeFromString(s"http://localhost:$nodePort")))
            )
          case None => fail(s"Expected ${XBackendServer.name} header not found")
        }

        response
          .attemptAs[WireResponse]
          .map(assertEquals(_, WireResponse(RequestID.Num(1), None, resultKo)))
          .leftMap(e => fail(e.toString))
          .value
      }
  }

  test("when the remote returns 500 (with a jrpc body)") {
    setup.use: (client, lobsterPort, _) =>
      val ok = Fixtures.someJrpcRequest.copy(params = Array(500).asJson.some)
      val r = Request[IO](uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"), method = Method.POST)
        .withEntity(RequestBody.single(ok))
      for _ <- client.run(r).use { response =>
          response
            .attemptAs[WireResponse]
            .map(assertEquals(_, WireResponse(RequestID.Num(1), None, resultKo)))
            .leftMap(e => fail(e.toString))
            .value
        }
      yield ()
  }

  private def fakeNode = {
    // the fake node returns a response with status taken from parameters
    def logic(jrpcRequests: RequestBody) =
      IO.println(s"➡ $jrpcRequests") *>
        (jrpcRequests.shape match
          case Shape.Single =>
            val id = jrpcRequests.values.head.id
            val status: Status = jrpcRequests.values.head.params
              .flatMap(
                _.asArray
                  .flatMap(_.head.asNumber)
                  .flatMap(_.toInt)
                  .flatMap(i => Status.fromInt(i).toOption)
              )
              .getOrElse(Status.BadRequest)
            val template = WireResponse(id, None, None)
            val response =
              if status.isSuccess then template.copy(result = resultOk) else template.copy(error = resultKo)
            Http4sResponse[IO](status = status).withEntity(response).pure
          case _ => IO.pure(Http4sResponse[IO](status = Status.BadRequest))
        )
    HttpRoutes.of[IO]:
      case r =>
        r.decode[RequestBody](logic)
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
