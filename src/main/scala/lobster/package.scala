package lobster
import cats.effect.IO
import cats.syntax.all.*
import io.circe.*

type Method = String
final case class JsonRPCRequest(id: String, jsonrpc: String, method: Method, params: Json) derives Codec
final case class JsonRPCResponse(id: String, result: Option[Json], error: Option[Json]) derives Codec

final case class HttpRequest(
    uri: String,
    body: JsonRPCRequest
)
trait HttpResponse
final case class JrpcResponse(
    statusCode: Int,
    body: JsonRPCResponse
) extends HttpResponse

enum Error extends HttpResponse:
  case NoRemoteAvailable

object HttpResponse:
  def ok(body: JsonRPCResponse): HttpResponse = JrpcResponse(200, body)

trait Remote:
  def apply(req: HttpRequest): IO[HttpResponse]
  def healthCheck: IO[Boolean] = IO.pure(true)
