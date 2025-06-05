package lobster
package remotes

import cats.data.NonEmptyList
import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream

class MethodSwitch(dispatch: Map[Method, Remote], default: Remote) extends Remote:

  def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    val groups = Stream.emits(req.body.values.groupBy(_.method).toList).covary[IO]

    val bodies = groups.map { (method, batch) =>
      val remote = dispatch.getOrElse(method, default)
      Stream
        .eval(remote(req.copy(body = RequestBody.multiple(batch))).value)
        .flatMap {
          case Some(result) => result.body
          case None         => Switch.onRemoteNotFound(batch)
        }
    }

    HttpResponse(200, bodies.parJoinUnbounded).pure

  def healthCheck: IO[Boolean] = true.pure

class QueryParamSwitch(param: (String, String), matched: Remote, otherwise: Remote) extends Remote:

  def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    if req.queryParams.exists(_ == param) then matched(req) else otherwise(req)

  def healthCheck: IO[Boolean] = true.pure

object Switch:
  def onRemoteNotFound(batch: NonEmptyList[WireRequest]): ResponseBody =
    val message = "switch predicate did not found an available remote"
    val error   = JrpcError(-32603, message, None)
    fs2.Stream.emits(batch.toList).map(req => WireResponse(req.id, None, Some(error)))

  def queryParam(param: (String, String), whenMatch: Remote, otherwise: Remote): Remote =
    QueryParamSwitch(param, whenMatch, otherwise)

  def method(switch: Map[Method, Remote], default: Remote): Remote =
    MethodSwitch(switch, default)
