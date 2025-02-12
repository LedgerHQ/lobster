package lobster

import cats.effect.IO
import cats.effect.ResourceIO
import cats.syntax.all.*
import com.comcast.ip4s.Port
import com.comcast.ip4s.host
import io.circe.Json
import org.http4s.HttpRoutes
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Router
import org.http4s.server.Server

object Fixtures {
  case class R(i: Int) extends Response
  case class RemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[Response] = IO.pure(R(i))
    override def healthCheck: IO[Boolean]              = IO.pure(healthy)

  val someJrpcRequest: JrpcRequest = JrpcRequest(id = 1, method = "method", params = Json.Null)
  val someRequest: HttpRequest = HttpRequest(
    uri = "uri",
    body = someJrpcRequest.pure,
    queryParams = Map.empty
  )

  def serve(routes: HttpRoutes[IO], port: Int): ResourceIO[Server] = {
    EmberServerBuilder
      .default[IO]
      .withHost(host"0.0.0.0")
      .withPort(Port.fromInt(port).get)
      .withHttpApp(Router("/" -> routes).orNotFound)
      .build
  }

}
