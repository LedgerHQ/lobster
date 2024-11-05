package lobster
import cats.effect.IO
import cats.syntax.all.*
import io.circe.*

type Method = String
final case class JsonRPCRequest(id: Int, jsonrpc: Option[String], method: Method, params: Json) derives Codec
final case class JsonRPCResponse(id: Int, result: Option[Json], error: Option[Json]) derives Codec

final case class HttpRequest(
    uri: String,
    body: JsonRPCRequest
)
trait HttpResponse
final case class JrpcResponse(
    statusCode: Int,
    body: JsonRPCResponse
) extends HttpResponse

def isInternalServerError(response: HttpResponse): Boolean = response match
  case JrpcResponse(status, _) => status >= 500 && status < 600
  case _                       => false

enum Error extends HttpResponse:
  case NoRemoteAvailable

object HttpResponse:
  def ok(body: JsonRPCResponse): HttpResponse = JrpcResponse(200, body)

trait Remote:
  def apply(req: HttpRequest): IO[HttpResponse]
  def healthCheck: IO[Boolean] = IO.pure(true)
