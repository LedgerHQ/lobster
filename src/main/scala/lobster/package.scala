package lobster
import cats.syntax.all.*
import io.circe.*

type Method = String
type Id     = Int | String

final case class JrpcRequest(id: Id, method: Method, params: Option[Json], jsonrpc: "2.0" = "2.0")
final case class JrpcResponse(id: Id, result: Option[Json], error: Option[Json], jsonrpc: "2.0" = "2.0")

type RequestBody  = Bag[JrpcRequest]
type ResponseBody = Bag[JrpcResponse]

sealed trait HttpMessage

final case class HttpRequest(
    uri: String,
    body: RequestBody,
    queryParams: Map[String, String]
) extends HttpMessage

final case class HttpResponse(statusCode: Int, body: ResponseBody) extends HttpMessage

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
