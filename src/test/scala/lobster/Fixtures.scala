package lobster

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json

object Fixtures {
  case class R(i: Int) extends Response
  case class RemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[Response] = IO.pure(R(i))
    override def healthCheck: IO[Boolean]                  = IO.pure(healthy)
  val someRequest = HttpRequest(
    uri = "uri",
    body = JsonRPCRequest(id = 1, jsonrpc = "jsonrpc".some, method = "method", params = Json.Null)
  )

}
