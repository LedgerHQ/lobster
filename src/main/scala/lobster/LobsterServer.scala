package lobster

import cats.data.Kleisli
import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port
import fs2.Chunk
import fs2.Stream
import lobster.*
import lobster.circe.given
import lobster.streams.*
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.dsl.io.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.headers.`Content-Type`
import org.http4s.server.Server

object LobsterServer {

  private def errorResponse(body: RequestBody, error: JrpcError): Stream[IO, WireResponse] =
    Stream.emits(body.toList).map(req => lobster.WireResponse(req.id, None, Some(error)))

  private def unavailable(body: RequestBody): Stream[IO, WireResponse] =
    errorResponse(body, JrpcError(-32603, "No remote available", None))

  private def logRequestBody(uri: String, body: RequestBody): IO[Unit] =
    body.values.traverse_ : request =>
      import request.*
      val line = s"[${body.fingerprint}] --> $uri $method id=$id params=${params.fold("")(_.noSpaces)})"
      scribe.cats.io.debug(line)

  private def logWireResponse(uri: String, body: RequestBody): WireResponse => IO[Unit] = response =>
    import response.*
    error match
      case Some(e) =>
        val errorString = s"code=${e.code} message=${e.message} data=${e.data.fold("")(_.noSpaces)}"
        scribe.cats.io.warn(s"[${body.fingerprint}] <-- $uri $id $errorString")
      case None =>
        scribe.cats.io.debug(s"[${body.fingerprint}] <-- $uri $id")
          *> scribe.cats.io.trace(s"[${body.fingerprint}] <-- $uri $id ${result.fold("")(_.noSpaces)}")

  private def logBodyCompleted(uri: String, body: RequestBody): Resource.ExitCase => IO[Unit] =
    exit => scribe.cats.io.debug(s"[${body.fingerprint}] <-- $uri Done: $exit")

  private def logUnavailable(uri: String, body: RequestBody): IO[Unit] =
    scribe.cats.io.warn(s"[${body.fingerprint}] xxx $uri No remote available")

  private val jsonBytesEncoder = EntityEncoder
    .streamEncoder[IO, Chunk[Byte]]
    .withContentType(`Content-Type`(MediaType.application.json))

  def routes(remote: Remote): HttpRoutes[IO] =
    HttpRoutes.of[IO] {
      case req if req.method == Method.POST =>
        req.as[RequestBody].flatMap { request =>
          val uri = req.uri.renderString

          logRequestBody(uri, request) *> remote(lobster.HttpRequest(uri, request, req.params)).value.map:
            case Some(lobster.HttpResponse(backendNames, status, response)) =>
              val body = response
                .evalTap(logWireResponse(uri, request))
                .through(responseBodyToByteStream(request.shape))
                .onFinalizeCase(logBodyCompleted(uri, request))

              val backendHeaders = Headers(backendNames.toSeq.map(XBackendServer.apply)*)

              Response[IO](status, headers = backendHeaders)
                .withEntity(body.chunks)(using jsonBytesEncoder)

            case None =>
              val body = Stream.eval(logUnavailable(uri, request)) >>
                unavailable(request)
                  .through(responseBodyToByteStream(request.shape))
              Response[IO](Status.ServiceUnavailable, body = body)
        }
    }

  def app(remote: Remote, default: HttpApp[IO]): HttpApp[IO] =
    val topology = routes(remote)
    Kleisli(req => topology(req).getOrElseF(default(req)))

  def entrypoint(host: Host, port: Port, remote: Remote, default: HttpApp[IO]): Resource[IO, Server] =
    EmberServerBuilder
      .default[IO]
      .withHost(host)
      .withPort(port)
      .withHttpApp(app(remote, default))
      .build

  def adminRoutes(remote: Remote): HttpRoutes[IO] = {
    HttpRoutes.of[IO] {
      case GET -> Root / "admin" / "probes" / "healthz" => Ok()
      case GET -> Root / "admin" / "probes" / "health" =>
        remote.healthCheck.flatMap {
          case true  => Ok()
          case false => ServiceUnavailable()
        }
    }
  }

  def adminApp(remote: Remote): HttpApp[IO] =
    adminRoutes(remote).orNotFound

  def admin(host: Host, port: Port, remote: Remote): Resource[IO, Server] =
    EmberServerBuilder
      .default[IO]
      .withHost(host)
      .withPort(port)
      .withHttpApp(adminApp(remote))
      .build
}
