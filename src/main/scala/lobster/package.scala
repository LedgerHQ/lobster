package lobster
import cats.data.NonEmptyList
import cats.effect.IO
import fs2.Stream
import io.circe.*
import org.http4s.Status

type Method = String

enum ParserMode:
  case Lenient
  case Strict

enum SwitchHealthMode:
  case AnyHealthy
  case AllHealthy
  case AlwaysEnabled // To be retro compatible and it is set as default

enum RequestID:
  case Num(value: Int)
  case Txt(value: String)

final case class JrpcError(code: Int, message: String, data: Option[Json])

final case class WireRequest(id: RequestID, method: Method, params: Option[Json], jsonrpc: Option[String] = Some("2.0"))

final case class WireResponse(
    id: RequestID,
    result: Option[Json],
    error: Option[JrpcError],
    jsonrpc: Option["2.0"] = Some("2.0")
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

final case class HttpRequest(
    uri: String,
    body: RequestBody,
    queryParams: Map[String, String]
):
  lazy val byID: Map[RequestID, WireRequest] = body.values.iterator.map(req => req.id -> req).toMap

final case class HttpResponse(
    status: Status,
    body: Stream[IO, LazyResponse[IO]]
)

enum JrpcResponseFilter:
  case IsError
  case IsSuccess
  case Not(pred: JrpcResponseFilter)

  def compile: WireResponse => Boolean = this match
    case IsError   => _.error.isDefined
    case IsSuccess => _.result.isDefined
    case Not(pred) =>
      val p = pred.compile
      response => !p(response)
