package lobster.remotes

import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream
import lobster.*
import org.http4s.Status

class MethodSwitch(dispatch: Map[Method, Remote], default: Remote) extends Remote:

  def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    val groups = req.body.groupBy(_.method).toNel

    val results = groups
      .parTraverse: (method, batch) =>
        val remote = dispatch.getOrElse(method, default)
        remote(req.copy(body = batch)).value
      .map: responses =>
        val names = responses.foldMap(opt => opt.foldMap(_.backendNames))
        val bodies = Stream.emits(responses.toList).map {
          case Some(response) => response.body
          case None           => Switch.onRemoteNotFound(req.body)
        }
        HttpResponse(names, Status.Ok, bodies.parJoinUnbounded)

    OptionT.liftF(results)

  def healthCheck: IO[Boolean] = true.pure

class QueryParamSwitch(param: (String, String), matched: Remote, otherwise: Remote) extends Remote:

  def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    if req.queryParams.exists(_ == param) then matched(req) else otherwise(req)

  def healthCheck: IO[Boolean] = true.pure

object Switch:
  def onRemoteNotFound(batch: Bag[WireRequest]): ResponseBody =
    val message = "switch predicate did not found an available remote"
    val error   = JrpcError(-32603, message, None)
    fs2.Stream.emits(batch.toList).map(req => WireResponse(req.id, None, Some(error)))

  def queryParam(param: (String, String), whenMatch: Remote, otherwise: Remote): Remote =
    QueryParamSwitch(param, whenMatch, otherwise)

  def method(switch: Map[Method, Remote], default: Remote): Remote =
    MethodSwitch(switch, default)
