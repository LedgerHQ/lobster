package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port
import fs2.Stream
import lobster.*
import lobster.circe.given
import lobster.streams.*
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.dsl.io.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Server
import org.typelevel.ci.CIString

object LobsterServer {
  val `X-Backend-Server`: CIString = CIString("X-Backend-Server")

  def errorResponse(body: RequestBody, error: JrpcError): Stream[IO, WireResponse] =
    Stream.emits(body.toList).map(req => lobster.WireResponse(req.id, None, Some(error)))

  def unavailable(body: RequestBody): Stream[IO, WireResponse] =
    errorResponse(body, JrpcError(-32603, "No remote available", None))

  def routes(remote: Remote): HttpRoutes[IO] =
    HttpRoutes.of[IO] { case req =>
      req.as[RequestBody].flatMap { request =>
        val uri = req.uri.renderString
        remote(lobster.HttpRequest(uri, request, req.params)).value.map:
          case Some(lobster.HttpResponse(backendNames, code, response)) =>
            val status = Status.fromInt(code).getOrElse(Status.Ok)
            val body   = response.through(responseBodyToByteStream(request.shape))
            Response[IO](
              status,
              body = body,
              headers = Headers(
                backendNames.map(server => Header.Raw(`X-Backend-Server`, server.renderString)).toSeq
              )
            )
          case None =>
            val status = Status.ServiceUnavailable
            val body   = unavailable(request).through(responseBodyToByteStream(request.shape))
            Response[IO](status, body = body)
      }
    }

  def app(remote: Remote): HttpApp[IO] =
    routes(remote).orNotFound

  def entrypoint(host: Host, port: Port, remote: Remote): Resource[IO, Server] =
    EmberServerBuilder
      .default[IO]
      .withHost(host)
      .withPort(port)
      .withHttpApp(app(remote))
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
