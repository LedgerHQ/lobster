package lobster.http4s

import cats.effect.IO
import cats.effect.kernel.Resource
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port
import lobster.*
import lobster.circe.given
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Server

object LobsterServer {
  def routes(remote: Remote): HttpRoutes[IO] =

    def unavailable(body: RequestBody): ResponseBody =
      val error = JrpcError(-32603, "No remote available", None)
      body.map(req => lobster.JrpcResponse(req.id, None, Some(error)))

    def expectationFailed(body: RequestBody): ResponseBody =
      val error = JrpcError(-32603, "Expectation failed", None)
      body.map(req => lobster.JrpcResponse(req.id, None, Some(error)))

    HttpRoutes.of[IO] { case req =>
      req.as[RequestBody].flatMap { body =>
        val uri = req.uri.renderString
        remote(lobster.HttpRequest(uri, body, req.params)).value.map:
          case Some(lobster.HttpResponse(code, response)) =>
            response.attemptReshape(body.shape) match
              case Some(response) =>
                val status = Status.fromInt(code).getOrElse(Status.Ok)
                Response[IO](status).withEntity(response)
              case None =>
                Response[IO](Status.ExpectationFailed).withEntity(expectationFailed(body))
          case None =>
            Response[IO](Status.ServiceUnavailable).withEntity(unavailable(body))
      }
    }

  def app(remote: Remote): HttpApp[IO] =
    routes(remote).orNotFound

  def of(host: Host, port: Port, remote: Remote): Resource[IO, Server] =
    EmberServerBuilder
      .default[IO]
      .withHost(host)
      .withPort(port)
      .withHttpApp(app(remote))
      .build
}
