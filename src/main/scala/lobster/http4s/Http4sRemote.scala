package lobster.http4s

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import lobster.{Response as LobsterResponse, *}
import lobster.circe.Codecs.given
import lobster.http4s.EntityDecoders.given
import org.http4s.*
import org.http4s.circe.*
import org.http4s.client.Client
import org.http4s.headers.Authorization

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
      val jrpcBody = response.attemptAs[ResponseBody].map(body => HttpResponse(response.status.code, body))
      val jsonBody = response.attemptAs[Json].map(json => makeError(response.status, req, json))
      val strBody  = response.as[String].map(body => makeError(response.status, req, body.asJson))

      (jrpcBody orElse jsonBody).getOrElseF(strBody)
    }
  }

  override def healthCheck: IO[Boolean] = true.pure

  private def makeError(status: Status, req: HttpRequest, error: Json) =
    HttpResponse(status.code, req.body.customMap(jrpcReq => JrpcResponse(jrpcReq.id, None, error = error.some)))

}
