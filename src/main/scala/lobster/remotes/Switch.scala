// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.syntax.all.*
import org.http4s.Status
import scala.util.matching.Regex

class MethodSwitch(dispatch: Map[RpcMethod, Remote], default: Remote, check: IO[Boolean]) extends Remote:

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
        remote(req.copy(body = batch)).tupleLeft(batch)
      .map: responses =>
        val streams = fs2.Stream.emits(responses).map { (batch, response) =>
          response match
            case RouteResult.NotFound        => Switch.onRemoteNotFound(batch)
            case RouteResult.Found(response) => response.body
        }

        RouteResult.Found(HttpResponse(Status.Ok, streams.parJoinUnbounded))

  def apply(req: HttpRequest): IO[RouteResult] =
    if req.body.values.tail.isEmpty then onSingleRequest(req) else onBatchRequest(req)

  override def healthCheck: IO[Boolean] = check

  override def dependencies: Map[String, Remote] = dispatch.map((k, v) => k.value -> v) + ("default" -> default)

case class QueryParamMatch(key: String, value: String)

class QueryParamSwitch(param: QueryParamMatch, matched: Remote, otherwise: Remote, check: IO[Boolean]) extends Remote:

  def apply(req: HttpRequest): IO[RouteResult] =
    if req.queryParams.get(param.key).contains(param.value) then matched(req) else otherwise(req)

  override def healthCheck: IO[Boolean] = check

class RegexpMethodSwitch(
    branches: IndexedSeq[Remote],
    combined: Regex,
    default: Remote,
    check: IO[Boolean]
) extends Remote:

  private def resolve(method: RpcMethod): Remote =
    combined.findFirstMatchIn(method.value) match
      case None    => default
      case Some(m) =>
        val idx = (1 to m.groupCount).indexWhere(i => m.group(i) != null)
        if idx < 0 then default else branches(idx)

  private def onSingleRequest(req: HttpRequest): IO[RouteResult] =
    resolve(req.body.values.head.method)(req)

  private def onBatchRequest(req: HttpRequest): IO[RouteResult] =
    val groups: Map[Remote, RequestBody] = req.body.values.foldl(Map.empty): (acc, r) =>
      val remote = resolve(r.method)
      acc.updatedWith(remote):
        case None       => Some(RequestBody.single(r))
        case Some(body) => Some(body.prepend(r))

    groups.toList
      .parTraverse: (remote, batch) =>
        remote(req.copy(body = batch)).tupleLeft(batch)
      .map: responses =>
        val streams = fs2.Stream.emits(responses).map { (batch, response) =>
          response match
            case RouteResult.NotFound        => Switch.onRemoteNotFound(batch)
            case RouteResult.Found(response) => response.body
        }
        RouteResult.Found(HttpResponse(Status.Ok, streams.parJoinUnbounded))

  def apply(req: HttpRequest): IO[RouteResult] =
    if req.body.values.tail.isEmpty then onSingleRequest(req) else onBatchRequest(req)

  override def healthCheck: IO[Boolean] = check

  override def dependencies: Map[String, Remote] =
    branches.zipWithIndex.map((r, i) => s"branch_$i" -> r).toMap + ("default" -> default)

object Switch:
  def onRemoteNotFound(batch: RequestBody): fs2.Stream[IO, ResponseFrame] =
    val error = JrpcError(-32603, "switch predicate did not found an available remote", None)
    fs2.Stream.emits(batch.toList).map(req => ResponseFrame.lobsterErrorResponse(req.id, error))

  def queryParam(param: QueryParamMatch, whenMatch: Remote, otherwise: Remote, healthMode: SwitchHealthMode): Remote =
    val remotes = Set(whenMatch, otherwise)
    val check   = compileHealthCheck(remotes, healthMode)
    QueryParamSwitch(param, whenMatch, otherwise, check)

  def method(
      switch: Map[RpcMethod, Remote],
      default: Remote,
      healthMode: SwitchHealthMode,
      routing: RoutingMode = RoutingMode.Exact
  ): Remote =
    val remotes = switch.values.toSet + default
    val check   = compileHealthCheck(remotes, healthMode)
    routing match
      case RoutingMode.Exact =>
        MethodSwitch(switch, default, check)
      case RoutingMode.Regexp =>
        val ordered = switch.toIndexedSeq
        val combined = ordered.map((m, _) => s"(${m.value})").mkString("|").r
        RegexpMethodSwitch(ordered.map(_._2), combined, default, check)

  private def compileHealthCheck(remotes: Set[Remote], healthMode: SwitchHealthMode): IO[Boolean] =
    healthMode match
      case SwitchHealthMode.AnyHealthy =>
        remotes.toList.parUnorderedTraverse(_.healthCheck).map(_.contains(true))
      case SwitchHealthMode.AllHealthy =>
        remotes.toList.parUnorderedTraverse(_.healthCheck).map(_.forall(identity))
      case SwitchHealthMode.AlwaysEnabled =>
        true.pure
