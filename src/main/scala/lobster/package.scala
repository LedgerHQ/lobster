package lobster
import cats.effect.IO
import io.circe.*
import org.http4s.Status
import org.http4s.Uri

type Method = String

enum RequestID:
  case Num(value: Int)
  case Txt(value: String)

final case class JrpcError(code: Int, message: String, data: Option[Json])

final case class WireRequest(id: RequestID, method: Method, params: Option[Json], jsonrpc: "2.0" = "2.0")
final case class WireResponse(id: RequestID, result: Option[Json], error: Option[JrpcError], jsonrpc: "2.0" = "2.0")

type RequestBody = Bag[WireRequest]

extension (body: RequestBody) def fingerprint: String = body.hashCode.toHexString

type ResponseBody = fs2.Stream[IO, WireResponse]

final case class HttpRequest(
    uri: String,
    body: RequestBody,
    queryParams: Map[String, String]
):
  lazy val byID = body.values.iterator.map(req => req.id -> req).toMap

final case class HttpResponse(
    backendNames: Set[Uri],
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
