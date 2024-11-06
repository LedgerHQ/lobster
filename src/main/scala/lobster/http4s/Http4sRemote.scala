package lobster.http4s

import cats.effect.IO
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.JrpcResponse.given
import lobster.Response as LobsterResponse
import lobster.http4s.Http4sRemote.RequestMiddleware
import org.http4s.*
import org.http4s.Credentials.Token
import org.http4s.Response as Http4sResponse
import org.http4s.circe.*
import org.http4s.circe.CirceEntityCodec.circeEntityDecoder
import org.http4s.client.Client
import org.http4s.headers.Authorization
import org.http4s.headers.Host

given EntityDecoder[IO, JrpcResponse] = jsonOf[IO, JrpcResponse]

case class Http4sError(originalResponse: Http4sResponse[IO]) extends LobsterResponse

class Http4sRemote(client: Client[IO], uri: Uri, middleware: RequestMiddleware) extends Remote {

  override def apply(req: HttpRequest): IO[LobsterResponse] = {
    val requestWithUri = Request[IO](method = Method.POST, uri = uri)
    // it can work without host header fixed in some situation, but HTTP/1.1 requires it
    val hostHeader = uri.host.map(host => Host(host.value, uri.port))
    val http4sRequest = hostHeader
      .fold(requestWithUri)(requestWithUri.putHeaders(_))
      .withEntity(req.body.asJson)
    client.run(middleware(http4sRequest)).use { response =>
      if response.status == Status.Ok then response.as[BatchedJrpcResponse].map(LobsterResponse.ok)
      else Http4sError(response).pure[IO]
    }
  }
}

object Http4sRemote {
  type RequestMiddleware = Request[IO] => Request[IO]
  val builder: Builder = Builder()
  case class Builder(requestMiddleware: RequestMiddleware = identity) {

    def authToken(token: String)(request: Request[IO]): Request[IO] =
      request.putHeaders(Authorization(Token(AuthScheme.Basic, token)))

    def onRequest(middleware: RequestMiddleware): Builder =
      copy(requestMiddleware = middleware andThen requestMiddleware)

    def withAuthToken(token: String): Builder = onRequest(authToken(token))

    def apply(client: Client[IO], uri: Uri): Http4sRemote =
      new Http4sRemote(client, uri, requestMiddleware)
  }

}
