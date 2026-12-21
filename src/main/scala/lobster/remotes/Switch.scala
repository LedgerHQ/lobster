// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Ref
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import io.circe.Json
import scala.annotation.tailrec
import scala.util.matching.Regex

/**
 * Serialises concurrent response streams at JSON-RPC object boundaries while preserving chunk
 * grouping and guaranteeing semaphore release on cancellation or error.
 */
private[remotes] def rpcObjectSyncPipe(sem: Semaphore[IO]): Pipe[IO, ResponseFrame, ResponseFrame] =
  stream =>
    Stream.eval(Ref.of[IO, Boolean](false)).flatMap { held =>
      val acquire: IO[Unit] = IO.uncancelable(poll => poll(sem.acquire) *> held.set(true))
      val release: IO[Unit] =
        IO.uncancelable(_ => held.getAndSet(false).flatMap(wasHeld => IO.whenA(wasHeld)(sem.release)))

      // Checks whether `chunk` starts outside an object and finishes cleanly at an object boundary
      // (zero or more complete objects), so it can be emitted intact under a single lock acquisition.
      @tailrec
      def endsOutsideObject(chunk: Chunk[ResponseFrame], idx: Int, inObj: Boolean): Boolean =
        if idx >= chunk.size then !inObj
        else
          chunk(idx) match
            case _: ResponseFrame.Header | _: ResponseFrame.ErrorHeader =>
              if inObj then false else endsOutsideObject(chunk, idx + 1, inObj = true)
            case _: ResponseFrame.Body | _: ResponseFrame.ErrorBody =>
              if !inObj then false else endsOutsideObject(chunk, idx + 1, inObj = true)
            case _: ResponseFrame.BodyEnd =>
              if !inObj then false else endsOutsideObject(chunk, idx + 1, inObj = false)
            case _: ResponseFrame.ErrorBodyEnd =>
              endsOutsideObject(chunk, idx + 1, inObj = false)

      def processChunk(chunk: Chunk[ResponseFrame], idx: Int, inObj: Boolean): Pull[IO, ResponseFrame, Boolean] =
        if idx >= chunk.size then Pull.pure(inObj)
        else
          chunk(idx) match
            case h: (ResponseFrame.Header | ResponseFrame.ErrorHeader) if !inObj =>
              Pull.eval(acquire) >> Pull.output1(h) >> processChunk(chunk, idx + 1, inObj = true)
            case e: (ResponseFrame.BodyEnd | ResponseFrame.ErrorBodyEnd) if !inObj =>
              Pull.eval(acquire) >> Pull.output1(e) >> Pull.eval(release) >> processChunk(chunk, idx + 1, inObj = false)
            case e: (ResponseFrame.BodyEnd | ResponseFrame.ErrorBodyEnd) if inObj =>
              Pull.output1(e) >> Pull.eval(release) >> processChunk(chunk, idx + 1, inObj = false)
            case f =>
              Pull.output1(f) >> processChunk(chunk, idx + 1, inObj)

      def go(s: Stream[IO, ResponseFrame], inObj: Boolean): Pull[IO, ResponseFrame, Unit] =
        s.pull.uncons.flatMap:
          case None =>
            if inObj then Pull.raiseError[IO](new RuntimeException("remote stream ended mid-object"))
            else Pull.done
          case Some((chunk, rest)) if chunk.isEmpty =>
            go(rest, inObj)
          case Some((chunk, rest)) if !inObj && endsOutsideObject(chunk, 0, inObj = false) =>
            Pull.eval(acquire) >> Pull.output(chunk) >> Pull.eval(release) >> go(rest, inObj = false)
          case Some((chunk, rest)) =>
            processChunk(chunk, 0, inObj).flatMap(nextInObj => go(rest, nextInObj))

      go(stream, inObj = false).stream.onFinalize(release)
    }

private def dispatchBatch(req: RPCRequest)(resolve: WireRequest => Remote): Stream[IO, ResponseFrame] =
  val groups: Map[Remote, RequestBody] = req.body.values.foldl(Map.empty): (acc, r) =>
    val remote = resolve(r)
    acc.updatedWith(remote):
      case None       => Some(RequestBody.single(r))
      case Some(body) => Some(body.prepend(r))

  if groups.size == 1 then groups.head._1(req)
  else
    Stream.eval(Semaphore[IO](1)).flatMap { sem =>
      Stream
        .emits(groups.toList)
        .map { (remote, batch) =>
          remote(req.withBody(batch)).through(rpcObjectSyncPipe(sem))
        }
        .parJoinUnbounded
    }

class MethodSwitch(dispatch: Map[RpcMethod, Remote], default: Remote, check: Check) extends Remote:

  private def onSingleRequest(req: RPCRequest): Stream[IO, ResponseFrame] =
    val remote = dispatch.getOrElse(req.body.values.head.method, default)
    remote(req)

  def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    if req.body.values.tail.isEmpty then onSingleRequest(req)
    else dispatchBatch(req)(r => dispatch.getOrElse(r.method, default))

  override def healthCheck: Check = check

  override def dependencies: Map[String, Remote] = dispatch.map((k, v) => k.value -> v) + ("default" -> default)

class QueryParamSwitch(key: String, dispatch: Map[String, Remote], default: Remote, check: Check) extends Remote:

  def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    val remote = req.metadata.get(key).flatMap(dispatch.get).getOrElse(default)
    remote(req)

  override def healthCheck: Check = check

  override def dependencies: Map[String, Remote] =
    dispatch.map((v, r) => s"$key=$v" -> r) + ("default" -> default)

class ParamSwitch(
    path: String,
    segments: List[ParamSwitch.PathSegment],
    dispatch: Map[String, Remote],
    default: Remote,
    check: Check
) extends Remote:

  private def resolve(wr: WireRequest): Remote =
    ParamSwitch.extractValue(wr.params, segments).flatMap(dispatch.get).getOrElse(default)

  def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    if req.body.values.tail.isEmpty then resolve(req.body.values.head)(req)
    else dispatchBatch(req)(resolve)

  override def healthCheck: Check = check

  override def dependencies: Map[String, Remote] =
    dispatch.map((v, r) => s"$path=$v" -> r) + ("default" -> default)

object ParamSwitch:

  enum PathSegment:
    case Index(value: Int)
    case Field(name: String)

  private val validPathPattern = """^\$(?:\[[0-9]+\]|\.[A-Za-z_][A-Za-z0-9_-]*)+$""".r
  private val segmentPattern   = """\[([0-9]+)\]|\.([A-Za-z_][A-Za-z0-9_-]*)""".r

  def parsePath(raw: String): Either[String, List[PathSegment]] =
    if !validPathPattern.matches(raw) then
      Left(s"Invalid ParamSwitch JSONPath '$raw': expected syntax like '$$[1].commitment', '$$[0]', or '$$.field'")
    else
      segmentPattern
        .findAllMatchIn(raw.drop(1))
        .toList
        .traverse { m =>
          Option(m.group(1)) match
            case Some(idx) =>
              idx.toIntOption
                .toRight(s"Invalid array index '$idx' in ParamSwitch path '$raw'")
                .map(PathSegment.Index.apply)
            case None =>
              Right(PathSegment.Field(m.group(2)))
        }

  private[remotes] def extractValue(params: Option[Json], segments: List[PathSegment]): Option[String] =
    @tailrec
    def step(current: Json, remaining: List[PathSegment]): Option[Json] =
      remaining match
        case Nil                            => Some(current)
        case PathSegment.Index(idx) :: tail =>
          current.asArray.flatMap(_.lift(idx)) match
            case Some(child) => step(child, tail)
            case None        => None
        case PathSegment.Field(field) :: tail =>
          current.asObject.flatMap(_.apply(field)) match
            case Some(child) => step(child, tail)
            case None        => None

    params.flatMap(step(_, segments)).flatMap { leaf =>
      leaf.asString
        .orElse(leaf.asBoolean.map(_.toString))
        .orElse(leaf.asNumber.map(_.toString))
        .orElse(Option.when(leaf.isNull)("null"))
    }

class RegexpMethodSwitch(
    branches: IndexedSeq[(Regex, Remote)],
    default: Remote,
    check: Check
) extends Remote:

  // Each pattern is matched alone: joined into one regex, capturing group numbers and names would collide.
  private def resolve(method: RpcMethod): Remote =
    branches.find(_._1.findFirstIn(method.value).isDefined).fold(default)(_._2)

  def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    if req.body.values.tail.isEmpty then resolve(req.body.values.head.method)(req)
    else dispatchBatch(req)(r => resolve(r.method))

  override def healthCheck: Check = check

  override def dependencies: Map[String, Remote] =
    branches.zipWithIndex.map { case ((_, r), i) => s"branch_$i" -> r }.toMap + ("default" -> default)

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

  def param(
      path: String,
      branches: Map[String, Remote],
      default: Remote,
      healthMode: SwitchHealthMode
  ): Either[String, Remote] =
    ParamSwitch.parsePath(path).map { segments =>
      val check = compileHealthCheck(branches.values.toSeq, default, healthMode)
      ParamSwitch(path, segments, branches, default, check)
    }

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
        RegexpMethodSwitch(switch.map((m, r) => (m.value.r, r)), default, check)

  private def compileHealthCheck(remotes: Seq[Remote], default: Remote, healthMode: SwitchHealthMode): Check =
    val all = remotes.prepended(default).toSet
    healthMode match
      case SwitchHealthMode.AnyHealthy    => Check.anyOf(all.map(_.healthCheck))
      case SwitchHealthMode.AllHealthy    => Check.allOf(all.map(_.healthCheck))
      case SwitchHealthMode.AlwaysEnabled => Check.always
