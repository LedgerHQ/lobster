// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.syntax.all.*
import io.circe.Json
import scala.annotation.tailrec
import scala.util.matching.Regex

private def dispatchBatch(req: RPCRequest)(resolve: WireRequest => Remote): ResponseStream =
  val groups: Map[Remote, RequestBody] = req.body.values.foldl(Map.empty): (acc, r) =>
    val remote = resolve(r)
    acc.updatedWith(remote):
      case None       => Some(RequestBody.single(r))
      case Some(body) => Some(body.prepend(r))

  if groups.size == 1 then ResponseStream.defer(groups.head._1(req))
  else ResponseStream.merge(groups.toList.map((remote, batch) => ResponseStream.defer(remote(req.withBody(batch)))))

class MethodSwitch(dispatch: Map[RpcMethod, Remote], default: Remote, check: Check) extends Remote:

  private def onSingleRequest(req: RPCRequest): ResponseStream =
    val remote = dispatch.getOrElse(req.body.values.head.method, default)
    remote(req)

  def apply(req: RPCRequest): ResponseStream =
    if req.body.values.tail.isEmpty then onSingleRequest(req)
    else dispatchBatch(req)(r => dispatch.getOrElse(r.method, default))

  override def healthCheck: Check = check

  override def dependencies: Map[String, Remote] = dispatch.map((k, v) => k.value -> v) + ("default" -> default)

class QueryParamSwitch(key: String, dispatch: Map[String, Remote], default: Remote, check: Check) extends Remote:

  def apply(req: RPCRequest): ResponseStream =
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

  def apply(req: RPCRequest): ResponseStream =
    if req.body.values.tail.isEmpty then
      val body = segments.headOption match
        case Some(ParamSwitch.PathSegment.Field(name)) => req.body.forParam(name)
        case _                                         => req.body.parsed
      resolve(body.values.head)(req)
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

  def apply(req: RPCRequest): ResponseStream =
    if req.body.values.tail.isEmpty then resolve(req.body.values.head.method)(req)
    else dispatchBatch(req)(r => resolve(r.method))

  override def healthCheck: Check = check

  override def dependencies: Map[String, Remote] =
    branches.zipWithIndex.map { case ((_, r), i) => s"branch_$i" -> r }.toMap + ("default" -> default)

object Switch:
  def onRemoteNotFound(batch: RequestBody): ResponseStream =
    val error = JrpcErrors.internalError("switch predicate did not found an available remote")
    ResponseStream.errors(batch.toList.map(_.id), error)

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
