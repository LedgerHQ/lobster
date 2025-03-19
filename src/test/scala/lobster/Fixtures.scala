package lobster

import cats.effect.IO
import cats.effect.ResourceIO
import cats.syntax.all.*
import com.comcast.ip4s.Port
import com.comcast.ip4s.host
import io.circe.Json
import io.circe.syntax.*
import org.http4s.HttpRoutes
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Router
import org.http4s.server.Server

object Fixtures {
  case class R(i: Int) extends Response
  case class RemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[Response] = IO.pure(R(i))
    override def healthCheck: IO[Boolean]              = IO.pure(healthy)

  def mkJrpcResponse(id: Int, i: Int): JrpcResponse = JrpcResponse(id = id, result = i.asJson.some, error = None)
  def resp200(jrpcResponse: JrpcResponse*)          = HttpResponse(200, jrpcResponse.toList)
  def mkJrpcRequest(method: String, id: Int = 1, params: Option[Json] = None) = JrpcRequest(id, method, params)

  case class HttpRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[HttpResponse] =
      IO.pure(HttpResponse(200, req.body.customMap(r => mkJrpcResponse(r.id, i))))
    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  val someJrpcRequest: JrpcRequest = JrpcRequest(id = 1, method = "method", params = None)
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
