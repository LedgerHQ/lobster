// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.IO
import fs2.Stream
import io.circe.*
import lobster.cache.ResponseCache
import org.http4s.Status
import scala.concurrent.duration.Deadline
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

  def prepend(req: WireRequest): RequestBody =
    RequestBody(Shape.Multiple, values.prepend(req))

object RequestBody:
  def single(req: WireRequest): RequestBody                  = RequestBody(Shape.Single, NonEmptyList.one(req))
  def multiple(reqs: NonEmptyList[WireRequest]): RequestBody = RequestBody(Shape.Multiple, reqs)
  def fromChunk(chunk: fs2.Chunk[WireRequest]): RequestBody  =
    require(chunk.nonEmpty, "Cannot create RequestBody from empty chunk")
    val values = NonEmptyList.fromListUnsafe(chunk.toList)
    RequestBody(Shape.Multiple, values)

enum WireBody:
  case Raw(parsed: RequestBody, bytes: scodec.bits.ByteVector)
  case Built(parsed: RequestBody)

  def parsed: RequestBody
  def shape: Shape                                 = parsed.shape
  def values: NonEmptyList[WireRequest]            = parsed.values
  def fingerprint: String                          = parsed.fingerprint
  def toList: List[WireRequest]                    = parsed.toList
  def map(f: RequestBody => RequestBody): WireBody = WireBody.Built(f(parsed))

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

// Marks the calls that a `Cache` sends to its store. With `keep`, the store keeps this response of the only call of
// the request, and answers nothing unless it fails. Without `keep`, it answers the calls that it has a response for.
final case class StoreCall(cacheName: String, keep: Option[StoredResponse] = None)
object StoreCall:
  /**
   * The stored responses first, then an empty result for each call without one.
   */
  def answer[K](calls: List[(WireRequest, K)], found: Map[K, ResponseCache.Entry]): List[ResponseFrame] =
    val (misses, hits) = calls.partitionMap((call, key) => found.get(key).map(call -> _).toRight(call))
    hits.flatMap((call, entry) => ResponseFrame.withId(entry.bytes, entry.bounds, call.id, entry.metadata).toList) ++
      misses.map(call => ResponseFrame.emptyResponse(call.id))

final case class StoredResponse(entry: ResponseCache.Entry, expiry: Deadline)

final case class RPCRequest(
    body: WireBody,
    metadata: Map[String, String] = Map.empty,
    userAgent: UserAgent = UserAgent.Unknown,
    transport: Transport = Transport.Http,
    store: Option[StoreCall] = None
):
  lazy val byID: Map[RequestID, WireRequest] = body.values.iterator.map(req => req.id -> req).toMap

  def withBody(body: RequestBody): RPCRequest = copy(body = WireBody.Built(body))

final case class HttpResponse(
    status: Status,
    body: Stream[IO, ResponseFrame]
)

/**
 * A log entry with a human-readable message and additional structured fields
 * merged flat into the top-level JSON log object (Datadog facets).
 * Extends `Message` so it can be passed directly to scribe's `warn`/`info`/etc.
 */
final case class StructuredLog(message: String, extra: JsonObject) extends Message[StructuredLog]:
  override def value: StructuredLog = this
  override def logOutput: LogOutput = new TextOutput(message)
