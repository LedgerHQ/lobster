package lobster.http4s

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import lobster.*
import lobster.Response as LobsterResponse
import lobster.circe.Codecs.given
import lobster.http4s.EntityDecoders.given
import lobster.http4s.Http4sRemote.RequestMiddleware
import org.http4s.*
import org.http4s.Credentials.Token
import org.http4s.Response as Http4sResponse
import org.http4s.circe.*
import org.http4s.client.Client
import org.http4s.headers.Authorization

case class Http4sError(status: Status, body: BatchedJrpcResponse) extends LobsterResponse

class Http4sRemote(client: Client[IO], uri: Uri, middleware: RequestMiddleware) extends Remote {

  override def apply(req: HttpRequest): IO[LobsterResponse] = {
    val requestWithUri = Request[IO](method = Method.POST, uri = uri)
    val http4sRequest  = requestWithUri.withEntity(req.body.asJson)
    val relayedStatus  = Set[Status.ResponseClass](Status.Successful, Status.ClientError)
    client
      .run(middleware(http4sRequest))
      .use: response =>
        if relayedStatus.contains(response.status.responseClass) then
          response
            .attemptAs[BatchedJrpcResponse]
            .value
            .flatMap:
              case Right(batchedJrpcResponse) => LobsterResponse.ok(batchedJrpcResponse).pure[IO]
              case Left(decodeFailure)        => handleDecodeFailure(response, req)
        else
          response
            .attemptAs[BatchedJrpcResponse]
            .value
            .flatMap:
              case Right(batchedJrpcResponse) => Http4sError(response.status, batchedJrpcResponse).pure[IO]
              case Left(decodeFailure)        => handleDecodeFailure(response, req)
  }

  private def handleDecodeFailure(response: Http4sResponse[IO], req: HttpRequest) =
    response
      .attemptAs[Json]
      .value
      .flatMap:
        case Right(json) => makeError(response.status, req, json).pure[IO]
        case Left(_)     => response.as[String].map(body => makeError(response.status, req, body.asJson))

  private def makeError(status: Status, req: HttpRequest, error: Json) =
    Http4sError(status, req.body.map(jrpcReq => JrpcResponse(jrpcReq.id, None, error = error.some)))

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
