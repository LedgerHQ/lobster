// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.IO
import fs2.Stream
import io.circe.*
import org.http4s.Status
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

final case class RequestBody(
    shape: Shape,
    values: NonEmptyList[WireRequest],
    rawBytes: Option[scodec.bits.ByteVector] = None
):
  def fingerprint: String = hashCode.toHexString

  override def equals(that: Any): Boolean = that match
    case other: RequestBody => shape == other.shape && values == other.values
    case _                  => false

  override def hashCode(): Int =
    31 * shape.hashCode() + values.hashCode()

  override def toString: String = s"RequestBody($shape, $values)"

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

final case class HttpRequest(
    uri: String,
    body: RequestBody,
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
    body: RequestBody,
    metadata: Map[String, String] = Map.empty,
    userAgent: UserAgent = UserAgent.Unknown,
    transport: Transport = Transport.Http
):
  lazy val byID: Map[RequestID, WireRequest] = body.values.iterator.map(req => req.id -> req).toMap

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
