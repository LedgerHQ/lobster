package lobster.tapir

import cats.data.NonEmptyList
import cats.effect.IO
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.circe.given
import lobster.mermaid.Flowchart
import scala.io.Source
import sttp.capabilities.fs2.Fs2Streams
import sttp.model.*
import sttp.tapir.*
import sttp.tapir.json.circe.jsonBody
import sttp.tapir.server.ServerEndpoint

given [A: Schema]: Schema[NonEmptyList[A]] =
  summon[Schema[List[A]]].map(NonEmptyList.fromList)(_.toList)

given [A: Schema]: Schema[Bag[A]] = Schema.derived

given request: Schema[lobster.BatchedJrpcRequest | lobster.JrpcRequest]    = Schema.any
given response: Schema[lobster.BatchedJrpcResponse | lobster.JrpcResponse] = Schema.any
val jrpc = endpoint
  .name("jrpc endpoint")
  .post
  .in(extractFromRequest(_.uri))
  .in(queryParams)
  .in(jsonBody[lobster.BatchedJrpcRequest | lobster.JrpcRequest])
  .out(statusCode and jsonBody[lobster.BatchedJrpcResponse | lobster.JrpcResponse])
  .errorOut(statusCode and jsonBody[lobster.BatchedJrpcResponse | lobster.JrpcResponse])

def unavailable(body: RequestBody): lobster.BatchedJrpcResponse | lobster.JrpcResponse =
  body.customMap(req => lobster.JrpcResponse(req.id, None, "No remote available".asJson.some))

def jrpcEP(remote: Remote): ServerEndpoint[Fs2Streams[IO], IO] = jrpc.serverLogic:
  (uri: Uri, queryParams: QueryParams, body: RequestBody) =>
    remote(lobster.HttpRequest(uri.toString, body, queryParams.toMap)).value.map:
      case Some(lobster.HttpResponse(statusCode, body)) => Right((StatusCode(statusCode), body))
      case None                                         => Left((StatusCode.ServiceUnavailable, unavailable(body)))

val flowchart = endpoint
  .name("flowchart")
  .in("")
  .get
  .out(htmlBodyUtf8)

def flowchartEp(desc: RemoteDesc): ServerEndpoint[Fs2Streams[IO], IO] = flowchart.serverLogicSuccess: Unit =>
  IO(Source.fromResource("mermaid/mermaid.html").mkString.replace("{{mermaid}}", Flowchart(desc)))
