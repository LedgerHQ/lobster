package lobster.tapir

import cats.effect.IO
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.circe.Codecs.given
import lobster.mermaid.Flowchart
import scala.io.Source
import sttp.capabilities.fs2.Fs2Streams
import sttp.model.*
import sttp.tapir.*
import sttp.tapir.json.circe.jsonBody
import sttp.tapir.server.ServerEndpoint

given request: Schema[lobster.BatchedJrpcRequest | lobster.JrpcRequest]    = Schema.any
given response: Schema[lobster.BatchedJrpcResponse | lobster.JrpcResponse] = Schema.any
val jrpc = endpoint
  .name("jrpc endpoint")
  .post
  .in(extractFromRequest(_.uri))
  .in(queryParams)
  .in(jsonBody[lobster.BatchedJrpcRequest | lobster.JrpcRequest])
  .out(statusCode)
  .out(jsonBody[lobster.BatchedJrpcResponse | lobster.JrpcResponse])
  .errorOut(statusCode.and(jsonBody[lobster.BatchedJrpcResponse | lobster.JrpcResponse]))

def jrpcEP(remote: Remote): ServerEndpoint[Fs2Streams[IO], IO] = jrpc.serverLogic:
  (uri: Uri, queryParams: QueryParams, jsonRpcRequest: lobster.BatchedJrpcRequest | lobster.JrpcRequest) =>
    lazy val unavailableResponse: lobster.BatchedJrpcResponse | lobster.JrpcResponse =
      jsonRpcRequest.customMap(req => lobster.JrpcResponse(req.id, None, "No remote available".asJson.some))
    remote(lobster.HttpRequest(uri.toString, jsonRpcRequest, queryParams.toMap)).map:
      case lobster.HttpResponse(statusCode, body)       => Right((StatusCode(statusCode), body))
      case lobster.http4s.Http4sError(status, response) => Left((StatusCode(status.code), response))
      case lobster.Error.NoRemoteAvailable              => Left((StatusCode.ServiceUnavailable, unavailableResponse))

val flowchart = endpoint
  .name("flowchart")
  .in("")
  .get
  .out(htmlBodyUtf8)

def flowchartEp(desc: RemoteDesc): ServerEndpoint[Fs2Streams[IO], IO] = flowchart.serverLogicSuccess: Unit =>
  IO(Source.fromResource("mermaid/mermaid.html").mkString.replace("{{mermaid}}", Flowchart(desc)))
