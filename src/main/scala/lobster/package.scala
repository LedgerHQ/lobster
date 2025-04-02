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

enum ResponseFilter:
  case StatusRange(fromInclusive: Int, toExclusive: Int)
  case And(left: ResponseFilter, right: ResponseFilter)
  case Or(left: ResponseFilter, right: ResponseFilter)
  case Not(filter: ResponseFilter)

  def predicate: Response => Boolean = this match
    case StatusRange(from, to) => {
      case HttpResponse(status, _) => status >= from && status < to
      case _                       => false
    }
    case And(left, right) =>
      val lhs = left.predicate
      val rhs = right.predicate
      resp => lhs(resp) && rhs(resp)
    case Or(left, right) =>
      val lhs = left.predicate
      val rhs = right.predicate
      resp => lhs(resp) || rhs(resp)
    case Not(filter) =>
      val pred = filter.predicate
      resp => !pred(resp)
