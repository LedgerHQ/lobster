// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.ResourceIO
import com.comcast.ip4s.Port
import com.comcast.ip4s.host
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import org.http4s.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Router
import org.http4s.server.Server

object Fixtures {

  case class RemoteMock(i: Int, healthy: Boolean) extends Remote:
    val uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / i, Query.empty)

    override def apply(req: HttpRequest): IO[RouteResult] =
      val responses = req.body.toList.map { r =>
        val idJson = r.id match
          case RequestID.Num(v) => v.asJson
          case RequestID.Txt(v) => v.asJson
        val json  = Json.obj("jsonrpc" -> "2.0".asJson, "id" -> idJson, "result" -> i.asJson)
        val bytes = fs2.Chunk.array(json.noSpaces.getBytes("UTF-8"))
        LazyResponse(errored = false, id = r.id, raw = cats.data.Chain(bytes))
      }
      IO.pure(RouteResult.Found(HttpResponse(Status.Ok, Stream.emits(responses))))

    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  def mkJrpcRequest(method: String, id: Int = 1, params: Option[Json] = None): WireRequest =
    WireRequest(RequestID.Num(id), RpcMethod(method), params)

  val someJrpcRequest: WireRequest = WireRequest(id = RequestID.Num(1), method = RpcMethod("method"), params = None)
  val someRequest: HttpRequest     = HttpRequest(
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
