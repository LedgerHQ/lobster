// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.IO
import io.circe.*
import java.nio.charset.StandardCharsets.UTF_8
import lobster.response.ResponseStream.Collected
import scribe.message.Message
import scribe.output.LogOutput
import scribe.output.TextOutput

opaque type RpcMethod = String
object RpcMethod:
  inline def apply(inline value: String): RpcMethod             = value
  extension (inline method: RpcMethod) inline def value: String = method

enum ParserMode:
  case Lenient
  case Strict

enum RequestIdMode:
  case PreserveType
  case CoerceNumericString

object RequestIdMode:
  def fromPreserveFlag(preserve: Boolean): RequestIdMode =
    if preserve then PreserveType else CoerceNumericString

enum SwitchHealthMode:
  case AnyHealthy
  case AllHealthy
  case AlwaysEnabled // To be retro compatible and it is set as default

enum FailoverHealthMode:
  case All
  case Any

enum RoutingMode:
  case Exact
  case Regexp

enum MethodFilterMode:
  case Allow
  case Deny

enum RequestID:
  case Num(value: Int)
  case Txt(value: String)

object RequestID:
  extension (id: RequestID)
    def show: String = id match
      case Num(v) => v.toString
      case Txt(v) => s""""$v""""

final case class WireRequest(
    id: RequestID,
    method: RpcMethod,
    params: Option[Json],
    jsonrpc: Option[String] = Some("2.0")
)

enum Version:
  case V1, V2

enum Shape:
  case Single
  case Multiple

final case class RequestBody(shape: Shape, values: NonEmptyList[WireRequest]):
  def fingerprint: String = hashCode.toHexString

  def toList: List[WireRequest] = values.toList

  // An out-of-order response cannot identify which of two calls with the same ID it belongs to.
  lazy val uniqueByID: Map[RequestID, WireRequest] =
    toList.groupBy(_.id).collect { case (id, List(call)) => id -> call }

  def prepend(req: WireRequest): RequestBody =
    RequestBody(Shape.Multiple, values.prepend(req))

object RequestBody:
  def single(req: WireRequest): RequestBody                  = RequestBody(Shape.Single, NonEmptyList.one(req))
  def multiple(reqs: NonEmptyList[WireRequest]): RequestBody = RequestBody(Shape.Multiple, reqs)
  def fromChunk(chunk: fs2.Chunk[WireRequest]): RequestBody  =
    require(chunk.nonEmpty, "Cannot create RequestBody from empty chunk")
    val values = NonEmptyList.fromListUnsafe(chunk.toList)
    RequestBody(Shape.Multiple, values)

enum WireBody(val parsed: RequestBody):
  case Raw(body: RequestBody, bytes: scodec.bits.ByteVector) extends WireBody(body)
  case Built(body: RequestBody)                              extends WireBody(body)
  case Attached(call: WireRequest, response: Collected)      extends WireBody(RequestBody.single(call))

  def shape: Shape                                 = parsed.shape
  def values: NonEmptyList[WireRequest]            = parsed.values
  def fingerprint: String                          = parsed.fingerprint
  def toList: List[WireRequest]                    = parsed.toList
  def map(f: RequestBody => RequestBody): WireBody =
    val next = f(parsed)
    this match
      case Attached(call, response) if next.shape == Shape.Single && next.values.head.id == call.id =>
        Attached(next.values.head, response)
      case _ => Built(next)

  def forParam(field: String): RequestBody = field match
    case "result" | "metadata" => materialized
    case _                     => parsed

  // A payload predicate followed by a network send must only decode the response once.
  lazy val materialized: RequestBody = this match
    case Attached(call, response) =>
      val result =
        io.circe.jawn.parseByteArray(response.bytes).flatMap(_.hcursor.get[Json]("result")).fold(throw _, identity)
      val fields = call.params.flatMap(_.asObject).getOrElse(JsonObject.empty).add("result", result)
      val params = response.metadata.fold(fields) { chunk =>
        val suffix = new String(chunk.toArray, UTF_8).stripPrefix(",")
        val extra  =
          io.circe.parser.parse(s"{$suffix}").flatMap(_.hcursor.get[Json]("__metadata")).fold(throw _, identity)
        fields.add("metadata", extra)
      }
      RequestBody.single(call.copy(params = Some(Json.fromJsonObject(params))))
    case _ => parsed

final case class HttpRequest(
    uri: String,
    body: WireBody,
    queryParams: Map[String, String],
    userAgent: UserAgent = UserAgent.Unknown
):
  lazy val byID: Map[RequestID, WireRequest] = body.values.iterator.map(req => req.id -> req).toMap

// How the client reached Lobster. A WebSocket request carries the session of its client, so that
// WebSocket remotes keep one upstream connection per client, and `written`, completed once its
// response is written, so that an upstream socket writes nothing else before it.
enum Transport:
  case Http
  case Ws(session: WsSession, written: Deferred[IO, Unit])

final case class RPCRequest(
    body: WireBody,
    metadata: Map[String, String] = Map.empty,
    userAgent: UserAgent = UserAgent.Unknown,
    transport: Transport = Transport.Http
):
  lazy val byID: Map[RequestID, WireRequest] = body.values.iterator.map(req => req.id -> req).toMap

  def withBody(body: RequestBody): RPCRequest = copy(body = this.body.map(_ => body))

object RPCRequest:
  // A call's identity is independent of the caller's JSON-RPC id.
  final case class Key(method: String, params: Option[Json], metadata: Map[String, String] = Map.empty)

  object Key:
    def from(call: WireRequest, metadata: Map[String, String]): Key = from(call.method.value, call.params, metadata)

    def from(method: String, params: Option[Json], metadata: Map[String, String]): Key =
      Key(method, params.filterNot(_.isNull), metadata)

/**
 * A log entry with a human-readable message and additional structured fields
 * merged flat into the top-level JSON log object (Datadog facets).
 * Extends `Message` so it can be passed directly to scribe's `warn`/`info`/etc.
 */
final case class StructuredLog(message: String, extra: JsonObject) extends Message[StructuredLog]:
  override def value: StructuredLog = this
  override def logOutput: LogOutput = new TextOutput(message)
