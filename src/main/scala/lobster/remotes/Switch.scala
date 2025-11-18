package lobster
package remotes

import cats.effect.IO
import cats.syntax.all.*
import org.http4s.Status

class MethodSwitch(dispatch: Map[Method, Remote], default: Remote) extends Remote:

  def onSingleRequest(req: HttpRequest): IO[RouteResult] =
    val remote = dispatch.getOrElse(req.body.values.head.method, default)
    remote(req)

  def onBatchRequest(req: HttpRequest): IO[RouteResult] =
    val groups: Map[Remote, RequestBody] = req.body.values.foldl(Map.empty): (acc, req) =>
      val remote = dispatch.getOrElse(req.method, default)
      acc.updatedWith(remote):
        case None       => Some(RequestBody.single(req))
        case Some(body) => Some(body.prepend(req))

    groups.toList
      .parTraverse: (remote, batch) =>
        remote(req.copy(body = batch))
      .map: responses =>
        val bodies = responses.map {
          case RouteResult.Found(response) => response.body
          case RouteResult.NotFound        => ResponseBody.Items(Switch.onRemoteNotFound(req.body))
        }
        RouteResult.Found(HttpResponse(Status.Ok, ResponseBody.Merged(bodies)))

  def apply(req: HttpRequest): IO[RouteResult] =
    if req.body.values.tail.isEmpty then onSingleRequest(req) else onBatchRequest(req)

  def healthCheck: IO[Boolean] = default.healthCheck.flatMap:
    case false =>
      dispatch.values.toList.parUnorderedTraverse(_.healthCheck).map(_.contains(true))
    case true => true.pure

class QueryParamSwitch(param: (String, String), matched: Remote, otherwise: Remote) extends Remote:

  def apply(req: HttpRequest): IO[RouteResult] =
    if req.queryParams.exists(_ == param) then matched(req) else otherwise(req)

  def healthCheck: IO[Boolean] = otherwise.healthCheck.flatMap:
    case false =>
      matched.healthCheck
    case true => true.pure

object Switch:
  def onRemoteNotFound(batch: RequestBody): fs2.Stream[IO, WireResponse] =
    val message = "switch predicate did not found an available remote"
    val error   = JrpcError(-32603, message, None)
    fs2.Stream.emits(batch.toList).map(req => WireResponse(req.id, None, Some(error)))

  def queryParam(param: (String, String), whenMatch: Remote, otherwise: Remote): Remote =
    QueryParamSwitch(param, whenMatch, otherwise)

  def method(switch: Map[Method, Remote], default: Remote): Remote =
    MethodSwitch(switch, default)
