package lobster.http4s.server

import cats.data.EitherT
import cats.effect.IO
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.HttpRequest as LobsterRequest
import lobster.Response as LobsterResponse
import lobster.http4s.Http4sError
import lobster.log4cats.lobsterLogger
import org.http4s.DecodeFailure
import org.http4s.EntityDecoder
import org.http4s.EntityEncoder
import org.http4s.Query
import org.http4s.Request as Http4sRequest
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.circe.*
import org.http4s.circe.CirceEntityCodec.circeEntityDecoder
import org.http4s.circe.jsonEncoderOf
import org.http4s.circe.jsonOf
import org.typelevel.log4cats.extras.LogLevel
import org.typelevel.log4cats.extras.LogMessage
object Adapter {

  given EntityDecoder[IO, JrpcRequest]  = jsonOf[IO, JrpcRequest]
  given EntityEncoder[IO, JrpcResponse] = jsonEncoderOf[IO, JrpcResponse]

  def adapt(using proxy: Remote)(req: Http4sRequest[IO]): IO[Http4sResponse[IO]] =
    EitherT(Adapter.adaptRequest(req))
      .leftSemiflatTap((e: DecodeFailure) =>
        LogMessage.log(LogMessage(LogLevel.Error, e.some, "Adapater error"), lobsterLogger)
      )
      .leftSemiflatMap(e => IO(Http4sResponse[IO](Status.BadRequest).withEntity(e.toString)))
      .semiflatMap(proxy.apply)
      .map(Adapter.adaptResponse)
      .value
      .map:
        case Right(response) => response
        case Left(response)  => response

  def adaptRequest(req: Http4sRequest[IO]): IO[Either[DecodeFailure, LobsterRequest]] = {
    val justUri = req.uri.copy(query = Query.empty, fragment = None).toString
    req
      .attemptAs[BatchedJrpcRequest]
      .map(LobsterRequest(justUri, _, req.params))
      .value
  }

  def adaptResponse(response: LobsterResponse): Http4sResponse[IO] = {
    response match {
      case HttpResponse(statusCode, body) =>
        Status
          .fromInt(statusCode)
          .map: status =>
            Http4sResponse[IO](status = status).withEntity(body.asJson)
          .getOrElse(internalServerError("Invalid status code"))
      case Http4sError(response) => response
      case _                     => internalServerError(s"Unhandled response $response")
    }
  }

  private def internalServerError(message: String): Http4sResponse[IO] =
    Http4sResponse[IO](Status.InternalServerError).withEntity(message)
}
