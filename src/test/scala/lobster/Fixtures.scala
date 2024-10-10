package lobster

import cats.effect.IO
import io.circe.Json

object Fixtures {
  case class R(i: Int) extends HttpResponse
  case class RemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[HttpResponse] = IO.pure(R(i))
    override def healthCheck: IO[Boolean]                  = IO.pure(healthy)
  val someRequest = HttpRequest(
    uri = "uri",
    body = JsonRPCRequest(id = "id", jsonrpc = "jsonrpc", method = "method", params = Json.Null)
  )

}
