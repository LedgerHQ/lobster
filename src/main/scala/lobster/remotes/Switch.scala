// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.syntax.all.*
import org.http4s.Status
import scala.util.matching.Regex

class MethodSwitch(dispatch: Map[RpcMethod, Remote], default: Remote, check: Check) extends Remote:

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
            case RouteResult.NotFound           => Switch.onRemoteNotFound(batch)
            case RouteResult.Exhausted(_)       => Switch.onRemoteExhausted(batch)
            case RouteResult.Found(response, _) => response.body
        }

        RouteResult.Found(HttpResponse(Status.Ok, streams.parJoinUnbounded))

  def apply(req: HttpRequest): IO[RouteResult] =
    if req.body.values.tail.isEmpty then onSingleRequest(req) else onBatchRequest(req)

  override def healthCheck: Check = check

  override def dependencies: Map[String, Remote] = dispatch.map((k, v) => k.value -> v) + ("default" -> default)

class QueryParamSwitch(key: String, dispatch: Map[String, Remote], default: Remote, check: Check) extends Remote:

  def apply(req: HttpRequest): IO[RouteResult] =
    val remote = req.queryParams.get(key).flatMap(dispatch.get).getOrElse(default)
    remote(req)

  override def healthCheck: Check = check

  override def dependencies: Map[String, Remote] =
    dispatch.map((v, r) => s"$key=$v" -> r) + ("default" -> default)

class RegexpMethodSwitch(
    branches: IndexedSeq[Remote],
    combined: Regex,
    default: Remote,
    check: Check
) extends Remote:

  private def resolve(method: RpcMethod): Remote =
    combined.findFirstMatchIn(method.value) match
      case None    => default
      case Some(m) =>
        branches.indices.find(i => m.group(i + 1) != null).fold(default)(branches)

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
            case RouteResult.NotFound           => Switch.onRemoteNotFound(batch)
            case RouteResult.Exhausted(_)       => Switch.onRemoteExhausted(batch)
            case RouteResult.Found(response, _) => response.body
        }
        RouteResult.Found(HttpResponse(Status.Ok, streams.parJoinUnbounded))

  def apply(req: HttpRequest): IO[RouteResult] =
    if req.body.values.tail.isEmpty then onSingleRequest(req) else onBatchRequest(req)

  override def healthCheck: Check = check

  override def dependencies: Map[String, Remote] =
    branches.zipWithIndex.map((r, i) => s"branch_$i" -> r).toMap + ("default" -> default)

object Switch:
  def onRemoteNotFound(batch: RequestBody): fs2.Stream[IO, ResponseFrame] =
    val error = JrpcError(-32603, "switch predicate did not found an available remote", None)
    fs2.Stream.emits(batch.toList).map(req => ResponseFrame.lobsterErrorResponse(req.id, error))

  def onRemoteExhausted(batch: RequestBody): fs2.Stream[IO, ResponseFrame] =
    val error = JrpcError(-32005, "Backpressure: rate limit exhausted", None)
    fs2.Stream.emits(batch.toList).map(req => ResponseFrame.lobsterErrorResponse(req.id, error))

  def queryParam(
      key: String,
      branches: Map[String, Remote],
      default: Remote,
      healthMode: SwitchHealthMode
  ): Remote =
    val check = compileHealthCheck(branches.values.toSeq, default, healthMode)
    QueryParamSwitch(key, branches, default, check)

  def method(
      switch: IndexedSeq[(RpcMethod, Remote)],
      default: Remote,
      healthMode: SwitchHealthMode,
      routing: RoutingMode = RoutingMode.Exact
  ): Remote =
    val check = compileHealthCheck(switch.map(_._2), default, healthMode)
    routing match
      case RoutingMode.Exact =>
        MethodSwitch(switch.toMap, default, check)
      case RoutingMode.Regexp =>
        val combined = switch.map((m, _) => s"(${m.value})").mkString("|").r
        RegexpMethodSwitch(switch.map(_._2), combined, default, check)

  private def compileHealthCheck(remotes: Seq[Remote], default: Remote, healthMode: SwitchHealthMode): Check =
    val all = remotes.prepended(default).toSet
    healthMode match
      case SwitchHealthMode.AnyHealthy    => Check.anyOf(all.map(_.healthCheck))
      case SwitchHealthMode.AllHealthy    => Check.allOf(all.map(_.healthCheck))
      case SwitchHealthMode.AlwaysEnabled => Check.always
