package lobster

import cats.data.OptionT
import cats.effect.IO
import cats.effect.ResourceIO
import cats.syntax.all.*
import com.comcast.ip4s.Port
import com.comcast.ip4s.host
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import org.http4s.HttpRoutes
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Router
import org.http4s.server.Server

object Fixtures {

  case class RemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
      OptionT.pure(HttpResponse(200, Stream.emits(req.body.values.map(r => mkJrpcResponse(r, i)).toList)))

    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  def mkJrpcResponse(req: WireRequest, i: Int): WireResponse =
    WireResponse(id = req.id, result = i.asJson.some, error = None)

  def mkJrpcRequest(method: String, id: Int = 1, params: Option[Json] = None) =
    WireRequest(RequestID.Num(id), method, params)

  case class HttpRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
      OptionT.liftF(IO.println(s"SuccessRemoteMock $req")) *>
        OptionT.pure(HttpResponse(200, Stream.emits(req.body.values.map(r => mkJrpcResponse(r, i)).toList)))
    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  val someJrpcRequest: WireRequest = WireRequest(id = RequestID.Num(1), method = "method", params = None)
  val someRequest: HttpRequest = HttpRequest(
    uri = "uri",
    body = RequestBody.single(someJrpcRequest),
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
