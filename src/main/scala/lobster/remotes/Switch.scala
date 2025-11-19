package lobster
package remotes

import cats.effect.IO
import cats.syntax.all.*
import org.http4s.Status

abstract class MethodSwitch(dispatch: Map[Method, Remote], default: Remote) extends Remote:

  private def onSingleRequest(req: HttpRequest): IO[RouteResult] =
    val remote = dispatch.getOrElse(req.body.values.head.method, default)
    remote(req)

  private def onBatchRequest(req: HttpRequest): IO[RouteResult] =
    val groups: Map[Remote, RequestBody] = req.body.values.foldl(Map.empty): (acc, req) =>
      val remote = dispatch.getOrElse(req.method, default)
      acc.updatedWith(remote):
        case None       => Some(RequestBody.single(req))
        case Some(body) => Some(body.prepend(req))

    groups.toList
      .parTraverse: (remote, batch) =>
        remote(req.copy(body = batch))
      .map: responses =>
        val streams = fs2.Stream.emits(responses).map {
          case RouteResult.NotFound        => ???
          case RouteResult.Found(response) => response.body
        }

        RouteResult.Found(HttpResponse(Status.Ok, streams.parJoinUnbounded))

  def apply(req: HttpRequest): IO[RouteResult] =
    if req.body.values.tail.isEmpty then onSingleRequest(req) else onBatchRequest(req)

abstract class QueryParamSwitch(param: (String, String), matched: Remote, otherwise: Remote) extends Remote:

  def apply(req: HttpRequest): IO[RouteResult] =
    if req.queryParams.exists(_ == param) then matched(req) else otherwise(req)

object Switch:
  def onRemoteNotFound(batch: RequestBody): fs2.Stream[IO, WireResponse] =
    val message = "switch predicate did not found an available remote"
    val error   = JrpcError(-32603, message, None)
    fs2.Stream.emits(batch.toList).map(req => WireResponse(req.id, None, Some(error)))

  def queryParam(param: (String, String), whenMatch: Remote, otherwise: Remote, healthMode: SwitchHealthMode): Remote =
    val remotes = Set(whenMatch, otherwise)
    healthMode match
      case SwitchHealthMode.AnyHealthy =>
        new QueryParamSwitch(param, whenMatch, otherwise):
          override def healthCheck: IO[Boolean] =
            remotes.toList.parUnorderedTraverse(_.healthCheck).map(_.contains(true))
      case SwitchHealthMode.AllHealthy =>
        new QueryParamSwitch(param, whenMatch, otherwise):
          override def healthCheck: IO[Boolean] =
            remotes.toList.parUnorderedTraverse(_.healthCheck).map(_.forall(identity))
      case SwitchHealthMode.AlwaysEnabled =>
        new QueryParamSwitch(param, whenMatch, otherwise):
          override def healthCheck: IO[Boolean] = true.pure

  def method(switch: Map[Method, Remote], default: Remote, healthMode: SwitchHealthMode): Remote =
    val remotes = switch.values.toSet + default
    healthMode match
      case SwitchHealthMode.AnyHealthy =>
        new MethodSwitch(switch, default):
          override def healthCheck: IO[Boolean] =
            remotes.toList.parUnorderedTraverse(_.healthCheck).map(_.contains(true))
      case SwitchHealthMode.AllHealthy =>
        new MethodSwitch(switch, default):
          override def healthCheck: IO[Boolean] =
            remotes.toList.parUnorderedTraverse(_.healthCheck).map(_.forall(identity))
      case SwitchHealthMode.AlwaysEnabled =>
        new MethodSwitch(switch, default):
          override def healthCheck: IO[Boolean] = true.pure
