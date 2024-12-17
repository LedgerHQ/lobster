package lobster.tapir

import cats.effect.IO
import lobster.*
import sttp.capabilities.fs2.Fs2Streams
import sttp.model.*
import sttp.tapir.*
import sttp.tapir.json.circe.jsonBody
import sttp.tapir.server.ServerEndpoint
import lobster.circe.Codecs.given

given Schema[lobster.BatchedJrpcRequest]  = Schema.any
given Schema[lobster.BatchedJrpcResponse] = Schema.any
val jrpc = endpoint
  .name("jrpc endpoint")
  .post
  .in(extractFromRequest(_.uri))
  .in(queryParams)
  .in(jsonBody[lobster.BatchedJrpcRequest])
  .out(statusCode)
  .out(jsonBody[lobster.BatchedJrpcResponse])

def jrpcEP(rootRemote: Remote): ServerEndpoint[Fs2Streams[IO], IO] = jrpc.serverLogic:
  (uri, queryParams, jsonRpcRequest) =>
    rootRemote(lobster.HttpRequest(uri.toString, jsonRpcRequest, queryParams.toMap)).map:
      case lobster.HttpResponse(statusCode, body) => Right((StatusCode(statusCode), body))
      case lobster.http4s.Http4sError(response)   => Left((StatusCode(500), response.bodyText.compile.toList.map(_.mkString)))
      case lobster.Error.NoRemoteAvailable        => Left((StatusCode(503), "no remotes are available"))
