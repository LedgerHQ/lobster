package lobster
import cats.effect.IO
import cats.syntax.all.*
import io.circe.*

type Method = String
type Id     = Int | String
final case class JrpcRequest(id: Id, method: Method, params: Option[Json], jsonrpc: "2.0" = "2.0")
final case class JrpcResponse(id: Id, result: Option[Json], error: Option[Json], jsonrpc: "2.0" = "2.0")
type BatchedJrpcRequest  = List[JrpcRequest]
type BatchedJrpcResponse = List[JrpcResponse]

type RequestBody  = BatchedJrpcRequest | JrpcRequest
type ResponseBody = BatchedJrpcResponse | JrpcResponse

extension (resp: ResponseBody)
  def toList: List[JrpcResponse] = resp match
    case t: JrpcResponse        => t.pure
    case l: BatchedJrpcResponse => l

extension (req: RequestBody)
  def customMap[A](f: JrpcRequest => A): A | List[A] = req match
    case t: JrpcRequest        => f(t)
    case l: BatchedJrpcRequest => l.map(f)
  def customMapList[A](f: JrpcRequest => A): List[A] = req match
    case t: JrpcRequest        => f(t).pure
    case l: BatchedJrpcRequest => l.map(f)

final case class HttpRequest(
    uri: String,
    body: RequestBody,
    queryParams: Map[String, String]
)
trait Response
final case class HttpResponse(statusCode: Int, body: ResponseBody) extends Response

enum Error extends Response:
  case NoRemoteAvailable

object Response:
  def ok(body: ResponseBody): Response = HttpResponse(200, body)

trait Remote:
  def apply(req: HttpRequest): IO[Response]
  def healthCheck: IO[Boolean] = IO.pure(true)

enum HttpResponseFilter:
  case StatusRange(fromInclusive: Int, toExclusive: Int)

  def compile: Response => Boolean = this match
    case StatusRange(from, to) => {
      case HttpResponse(status, _) => status >= from && status < to
      case _                       => false
    }

enum JrpcResponseFilter:
  case IsError
  case IsSuccess
  case Not(pred: JrpcResponseFilter)

  def compile: JrpcResponse => Boolean = this match
    case IsError   => _.error.isDefined
    case IsSuccess => _.result.isDefined
    case Not(pred) =>
      val p = pred.compile
      response => !p(response)
