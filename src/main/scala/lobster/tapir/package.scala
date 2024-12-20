package lobster.tapir

import cats.effect.IO
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.circe.Codecs.given
import lobster.mermaid.Flowchart
import sttp.capabilities.fs2.Fs2Streams
import sttp.model.*
import sttp.tapir.*
import sttp.tapir.CodecFormat.TextHtml
import sttp.tapir.json.circe.jsonBody
import sttp.tapir.server.ServerEndpoint

import scala.io.Source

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
  .errorOut(statusCode.and(jsonBody[lobster.BatchedJrpcResponse]))

def jrpcEP(remote: Remote): ServerEndpoint[Fs2Streams[IO], IO] = jrpc.serverLogic: (uri, queryParams, jsonRpcRequest) =>
  lazy val unavailableResponse =
    jsonRpcRequest.map(req => lobster.JrpcResponse(req.id, None, "No remote available".asJson.some))
  remote(lobster.HttpRequest(uri.toString, jsonRpcRequest, queryParams.toMap)).map:
    case lobster.HttpResponse(statusCode, body)       => Right((StatusCode(statusCode), body))
    case lobster.http4s.Http4sError(status, response) => Left((StatusCode(status.code), response))
    case lobster.Error.NoRemoteAvailable              => Left((StatusCode.ServiceUnavailable, unavailableResponse))

val flowchart = endpoint
  .name("flowchart")
  .get
  .out(htmlBodyUtf8)

def flowchartEp(desc: RemoteDesc): ServerEndpoint[Fs2Streams[IO], IO] = flowchart.serverLogicSuccess: Unit =>
  Flowchart(desc).flatMap: mermaid =>
    IO(Source.fromResource("mermaid/mermaid.html").mkString.replace("{{mermaid}}", mermaid))