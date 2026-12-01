// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import scala.util.matching.Regex

private[remotes] def rpcObjectSyncPipe(sem: Semaphore[IO]): Pipe[IO, ResponseFrame, ResponseFrame] =
  stream =>
    def go(s: Stream[IO, ResponseFrame]): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons1.flatMap:
        case None                                  => Pull.done
        case Some((h: ResponseFrame.Header, rest)) =>
          Pull.eval(sem.acquire) >> Pull.output1(h) >> inRpcObject(rest)
        case Some((h: ResponseFrame.ErrorHeader, rest)) =>
          Pull.eval(sem.acquire) >> Pull.output1(h) >> inRpcObject(rest)
        case Some((e: ResponseFrame.ErrorBodyEnd, rest)) =>
          Pull.eval(sem.acquire) >> Pull.output1(e) >> Pull.eval(sem.release) >> go(rest)
        case Some((f, rest)) => Pull.output1(f) >> go(rest)

    def inRpcObject(s: Stream[IO, ResponseFrame]): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons1.flatMap:
        case None => Pull.raiseError[IO](new RuntimeException("remote stream ended mid-object"))
        case Some((e: (ResponseFrame.BodyEnd | ResponseFrame.ErrorBodyEnd), rest)) =>
          Pull.output1(e) >> Pull.eval(sem.release) >> go(rest)
        case Some((f, rest)) => Pull.output1(f) >> inRpcObject(rest)

    go(stream).stream

class MethodSwitch(dispatch: Map[RpcMethod, Remote], default: Remote, check: Check) extends Remote:

  private def onSingleRequest(req: RPCRequest): Stream[IO, ResponseFrame] =
    val remote = dispatch.getOrElse(req.body.values.head.method, default)
    remote(req)

  private def onBatchRequest(req: RPCRequest): Stream[IO, ResponseFrame] =
    val groups: Map[Remote, RequestBody] = req.body.values.foldl(Map.empty): (acc, r) =>
      val remote = dispatch.getOrElse(r.method, default)
      acc.updatedWith(remote):
        case None       => Some(RequestBody.single(r))
        case Some(body) => Some(body.prepend(r))

    Stream.eval(Semaphore[IO](1)).flatMap { sem =>
      Stream
        .emits(groups.toList)
        .map { (remote, batch) =>
          remote(req.copy(body = batch)).through(rpcObjectSyncPipe(sem))
        }
        .parJoinUnbounded
    }

  def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    if req.body.values.tail.isEmpty then onSingleRequest(req) else onBatchRequest(req)

  override def healthCheck: Check = check

  override def dependencies: Map[String, Remote] = dispatch.map((k, v) => k.value -> v) + ("default" -> default)

class QueryParamSwitch(key: String, dispatch: Map[String, Remote], default: Remote, check: Check) extends Remote:

  def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    val remote = req.metadata.get(key).flatMap(dispatch.get).getOrElse(default)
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

  private def onSingleRequest(req: RPCRequest): Stream[IO, ResponseFrame] =
    resolve(req.body.values.head.method)(req)

  private def onBatchRequest(req: RPCRequest): Stream[IO, ResponseFrame] =
    val groups: Map[Remote, RequestBody] = req.body.values.foldl(Map.empty): (acc, r) =>
      val remote = resolve(r.method)
      acc.updatedWith(remote):
        case None       => Some(RequestBody.single(r))
        case Some(body) => Some(body.prepend(r))

    Stream.eval(Semaphore[IO](1)).flatMap { sem =>
      Stream
        .emits(groups.toList)
        .map { (remote, batch) =>
          remote(req.copy(body = batch)).through(rpcObjectSyncPipe(sem))
        }
        .parJoinUnbounded
    }

  def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    if req.body.values.tail.isEmpty then onSingleRequest(req) else onBatchRequest(req)

  override def healthCheck: Check = check

  override def dependencies: Map[String, Remote] =
    branches.zipWithIndex.map((r, i) => s"branch_$i" -> r).toMap + ("default" -> default)

object Switch:
  def onRemoteNotFound(batch: RequestBody): Stream[IO, ResponseFrame] =
    val error = JrpcErrors.internalError("switch predicate did not found an available remote")
    Stream.emits(batch.toList).map(req => ResponseFrame.lobsterErrorResponse(req.id, error))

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
