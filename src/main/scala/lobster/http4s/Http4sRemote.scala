package lobster.http4s

import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import java.nio.channels.ClosedChannelException
import lobster.HttpRequest
import lobster.HttpResponse
import lobster.JrpcResponse
import lobster.Remote
import lobster.ResponseBody
import lobster.circe.given
import lobster.http4s.EntityDecoders.given
import org.http4s.*
import org.http4s.circe.*
import org.http4s.client.Client
import org.http4s.headers.Authorization
import scala.concurrent.duration.*

class Http4sRemote(client: Client[IO], uri: Uri, auth: Option[BasicCredentials]) extends Remote {
  val base = {
    val request = Request[IO](method = Method.POST, uri = uri)
    auth match
      case None        => request
      case Some(token) => request.putHeaders(Authorization(token))
  }

  def call(req: HttpRequest, retries: Int): IO[HttpResponse] = {
    val request = base.withEntity(req.body.asJson)
    client
      .run(request)
      .use { response =>
        val jrpcBody = response.attemptAs[ResponseBody].map(body => HttpResponse(response.status.code, body))
        val jsonBody = response.attemptAs[Json].map(json => makeError(response.status, req, json))
        val strBody  = response.as[String].map(body => makeError(response.status, req, body.asJson))

        (jrpcBody orElse jsonBody).getOrElseF(strBody)
      }
      .handleErrorWith:
        // this error is likely linked to the server closing abruptly the connection
        // here we retry a maximum of 5 times with a small delay for the dust to settle
        // This could be greatly improved using a proper `Retry` remote
        // Also this could be a Client[IO] middleware
        case e: ClosedChannelException =>
          def msg = s"Http4sRemote($uri): ClosedChannelException (retries left: $retries)"
          if retries > 0
          then scribe.cats.io.warn(msg).andWait(50.millis) *> call(req, retries - 1)
          else scribe.cats.io.error(msg).as(makeError(Status.InternalServerError, req, e.toString.asJson))

  }

  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    OptionT.liftF(call(req, 5))

  override def healthCheck: IO[Boolean] = true.pure

  private def makeError(status: Status, req: HttpRequest, error: Json) =
    HttpResponse(status.code, req.body.map(jrpcReq => JrpcResponse(jrpcReq.id, None, error = error.some)))

}
