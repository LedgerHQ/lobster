package lobster.tapir

import cats.data.NonEmptyList
import cats.effect.IO
import cats.syntax.all.*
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

given Schema[JrpcRequest]  = Schema.any // TODO
given Schema[JrpcResponse] = Schema.any // TODO

val jrpc = endpoint
  .name("jrpc endpoint")
  .post
  .in(extractFromRequest(_.uri))
  .in(queryParams)
  .in(jsonBody[Bag[JrpcRequest]])
  .out(statusCode and jsonBody[Bag[JrpcResponse]])
  .errorOut(statusCode and jsonBody[Bag[JrpcResponse]])

def unavailable(body: RequestBody): ResponseBody =
  val error = JrpcError(-32603, "No remote available", None)
  body.map(req => lobster.JrpcResponse(req.id, None, error.some))

def jrpcEP(remote: Remote): ServerEndpoint[Fs2Streams[IO], IO] = jrpc.serverLogic:
  (uri: Uri, queryParams: QueryParams, request: RequestBody) =>
    remote(lobster.HttpRequest(uri.toString, request, queryParams.toMap)).value.map:
      case Some(lobster.HttpResponse(statusCode, response)) =>
        response.attemptReshape(request.shape) match
          case Some(response) => Right((StatusCode(statusCode), response))
          case None           => Left((StatusCode.ExpectationFailed, ???))
      case None =>
        Left((StatusCode.ServiceUnavailable, unavailable(request)))

val flowchart = endpoint
  .name("flowchart")
  .in("")
  .get
  .out(htmlBodyUtf8)

def flowchartEp(desc: RemoteDesc): ServerEndpoint[Fs2Streams[IO], IO] = flowchart.serverLogicSuccess: Unit =>
  IO(Source.fromResource("mermaid/mermaid.html").mkString.replace("{{mermaid}}", Flowchart(desc)))
