package lobster.http4s

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import lobster.{Response as LobsterResponse, *}
import lobster.circe.Codecs.given
import lobster.http4s.EntityDecoders.given
import org.http4s.{Response as Http4sResponse, *}
import org.http4s.circe.*
import org.http4s.client.Client
import org.http4s.headers.Authorization

case class Http4sError(status: Status, body: ResponseBody) extends LobsterResponse

class Http4sRemote(client: Client[IO], uri: Uri, auth: Option[BasicCredentials]) extends Remote {
  val base = {
    val request = Request[IO](method = Method.POST, uri = uri)
    auth match
      case None        => request
      case Some(token) => request.putHeaders(Authorization(token))
  }

  override def apply(req: HttpRequest): IO[LobsterResponse] = {
    val request = base.withEntity(req.body.asJson)
    client.run(request).use { response =>
      response.attemptAs[ResponseBody].value.flatMap {
        // that case handles any http response with a valid jrpc body (200, 400, 500, etc)
        case Right(batchedJrpcResponse) => HttpResponse(response.status.code, batchedJrpcResponse).pure[IO]
        case Left(decodeFailure)        => handleDecodeFailure(response, req)
      }
    }
  }

  override def healthCheck: IO[Boolean] = true.pure

  private def handleDecodeFailure(response: Http4sResponse[IO], req: HttpRequest) =
    response.attemptAs[Json].value.flatMap {
      case Right(json) => makeError(response.status, req, json).pure[IO]
      case Left(_)     => response.as[String].map(body => makeError(response.status, req, body.asJson))
    }

  private def makeError(status: Status, req: HttpRequest, error: Json) =
    Http4sError(status, req.body.customMap(jrpcReq => JrpcResponse(jrpcReq.id, None, error = error.some)))

}
