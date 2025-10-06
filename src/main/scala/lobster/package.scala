package lobster
import cats.data.NonEmptyList
import cats.effect.IO
import io.circe.*
import org.http4s.Status

type Method = String

enum RequestID:
  case Num(value: Int)
  case Txt(value: String)

final case class JrpcError(code: Int, message: String, data: Option[Json])

final case class WireRequest(id: RequestID, method: Method, params: Option[Json], jsonrpc: "2.0" = "2.0")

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
  def fromChunk(chunk: fs2.Chunk[WireRequest]): RequestBody =
    require(chunk.nonEmpty, "Cannot create RequestBody from empty chunk")
    val values = NonEmptyList.fromListUnsafe(chunk.toList)
    RequestBody(Shape.Multiple, values)

enum ResponseBody:
  case Bytes(shape: Shape, stream: fs2.Stream[IO, Byte])
  case Items(shape: Shape, stream: fs2.Stream[IO, WireResponse])

  def items: fs2.Stream[IO, WireResponse] = this match
    case body: Bytes => body.stream.through(streams.byteStreamToResponseBody(body.shape))
    case body: Items => body.stream

  def bytes: fs2.Stream[IO, Byte] = this match
    case body: Bytes => body.stream
    case body: Items => body.stream.through(streams.responseBodyToByteStream(body.shape))

final case class HttpRequest(
    uri: String,
    body: RequestBody,
    queryParams: Map[String, String]
):
  lazy val byID = body.values.iterator.map(req => req.id -> req).toMap

final case class HttpResponse(
    status: Status,
    body: ResponseBody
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
