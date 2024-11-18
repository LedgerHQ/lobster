package lobster
import cats.effect.IO
import cats.syntax.all.*
import io.circe.*

type Method = String
final case class JrpcRequest(id: Int, method: Method, params: Json, jsonrpc: "2.0" = "2.0") derives Codec
final case class JrpcResponse(id: Int, result: Option[Json], error: Option[Json], jsonrpc: "2.0" = "2.0") derives Codec
type BatchedJrpcRequest  = List[JrpcRequest]
type BatchedJrpcResponse = List[JrpcResponse]

final case class HttpRequest(
    uri: String,
    body: BatchedJrpcRequest,
    queryParams: Map[String, String]
)
trait Response
final case class HttpResponse(statusCode: Int, body: BatchedJrpcResponse) extends Response

def isInternalServerError(response: Response): Boolean = response match
  case HttpResponse(status, _) => status >= 500 && status < 600
  case _                       => false

enum Error extends Response:
  case NoRemoteAvailable

object Response:
  def ok(body: BatchedJrpcResponse): Response = HttpResponse(200, body)

trait Remote:
  def apply(req: HttpRequest): IO[Response]
  def healthCheck: IO[Boolean] = IO.pure(true)
  
class MapRequest(downstream: Remote, f: HttpRequest => HttpRequest) extends Remote:
  override def apply(req: HttpRequest): IO[Response] = downstream(f(req))

class MapResponse(upstream: Remote, f: Response => Response) extends Remote:
  override def apply(req: HttpRequest): IO[Response] = upstream(req).map(f)

