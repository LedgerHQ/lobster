package lobster
import cats.effect.IO
import cats.syntax.all.*
import io.circe.*

type Method = String
final case class JsonRPCRequest(id: Int, jsonrpc: Option[String], method: Method, params: Json) derives Codec
final case class JsonRPCResponse(id: Int, result: Option[Json], error: Option[Json]) derives Codec
final case class BatchedRequest(requests: List[JsonRPCRequest]) derives Codec
final case class BatchedResponse(responses: List[JsonRPCResponse]) derives Codec

final case class HttpRequest(
    uri: String,
    body: JsonRPCRequest
)
trait Response
final case class HttpResponse(
    statusCode: Int,
    body: JsonRPCResponse
) extends Response

def isInternalServerError(response: Response): Boolean = response match
  case HttpResponse(status, _) => status >= 500 && status < 600
  case _                       => false

enum Error extends Response:
  case NoRemoteAvailable

object Response:
  def ok(body: JsonRPCResponse): Response = HttpResponse(200, body)

trait Remote:
  def apply(req: HttpRequest): IO[Response]
  def healthCheck: IO[Boolean] = IO.pure(true)
