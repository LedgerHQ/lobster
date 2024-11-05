package lobster.http4s

import cats.data.EitherT
import cats.effect.IO
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.logger.lobsterLogger
import org.http4s.DecodeFailure
import org.http4s.EntityDecoder
import org.http4s.EntityEncoder
import org.http4s.Request
import org.http4s.Response
import org.http4s.Status
import org.http4s.circe.*
import org.http4s.circe.jsonEncoderOf
import org.http4s.circe.jsonOf
import org.typelevel.log4cats.extras.LogLevel
import org.typelevel.log4cats.extras.LogMessage

object Frontend {

  given EntityDecoder[IO, JsonRPCRequest]  = jsonOf[IO, JsonRPCRequest]
  given EntityEncoder[IO, JsonRPCResponse] = jsonEncoderOf[IO, JsonRPCResponse]

  def adapt(using proxy: Remote)(req: Request[IO]): IO[Response[IO]] = {
    EitherT(Frontend.adaptRequest(req))
      .semiflatMap(proxy.apply)
      .map(Frontend.adaptResponse)
      .leftSemiflatTap((e: DecodeFailure) =>
        LogMessage.log(LogMessage(LogLevel.Error, e.some, "Adapater error"), lobsterLogger)
      )
      .leftSemiflatMap(e => IO(Response[IO](Status.BadRequest).withEntity(e.toString)))
      .value
      .map:
        case Right(response) => response
        case Left(response)  => response
  }

  def adaptRequest(req: Request[IO]): IO[Either[DecodeFailure, HttpRequest]] = {
    req
      .attemptAs[JsonRPCRequest]
      .map: jrpc =>
        HttpRequest(req.uri.toString, jrpc)
      .value
  }

  def adaptResponse(response: HttpResponse): Response[IO] = {
    response match {
      case JrpcResponse(statusCode, body) =>
        Status
          .fromInt(statusCode)
          .map: status =>
            Response[IO](status = status).withEntity(body.asJson)
          .getOrElse(internalServerError("Invalid status code"))
      case Http4sError(response) => response
      case _                     => internalServerError(s"Unhandled response $response")
    }
  }

  private def internalServerError(message: String): Response[IO] = {
    Response[IO](Status.InternalServerError).withEntity(message)
  }
}
