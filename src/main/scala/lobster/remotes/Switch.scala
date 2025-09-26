package lobster
package remotes

import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream
import org.http4s.Status

class MethodSwitch(dispatch: Map[Method, Remote], default: Remote) extends Remote:

  def apply(req: HttpRequest): OptionT[IO, HttpResponse] =

    val groups: Map[Remote, RequestBody] = req.body.values.foldl(Map.empty): (acc, req) =>
      val remote = dispatch.getOrElse(req.method, default)
      acc.updatedWith(remote):
        case None       => Some(RequestBody.single(req))
        case Some(body) => Some(body.prepend(req))

    val results = groups.toList
      .parTraverse: (remote, batch) =>
        remote(req.copy(body = batch)).value
      .map: responses =>
        val bodies = Stream.emits(responses.toList).map {
          case Some(response) => response.body
          case None           => Switch.onRemoteNotFound(req.body)
        }
        val finalizers = responses.traverse_ :
          case Some(response) => response.finalizer
          case None           => IO.unit

        HttpResponse(Status.Ok, bodies.parJoinUnbounded, finalizers.uncancelable)

    OptionT.liftF(results)

  def healthCheck: IO[Boolean] = true.pure

class QueryParamSwitch(param: (String, String), matched: Remote, otherwise: Remote) extends Remote:

  def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    if req.queryParams.exists(_ == param) then matched(req) else otherwise(req)

  def healthCheck: IO[Boolean] = true.pure

object Switch:
  def onRemoteNotFound(batch: RequestBody): ResponseBody =
    val message = "switch predicate did not found an available remote"
    val error   = JrpcError(-32603, message, None)
    fs2.Stream.emits(batch.toList).map(req => WireResponse(req.id, None, Some(error)))

  def queryParam(param: (String, String), whenMatch: Remote, otherwise: Remote): Remote =
    QueryParamSwitch(param, whenMatch, otherwise)

  def method(switch: Map[Method, Remote], default: Remote): Remote =
    MethodSwitch(switch, default)
