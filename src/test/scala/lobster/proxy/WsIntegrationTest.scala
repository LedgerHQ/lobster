// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.proxy

import cats.effect.IO
import com.comcast.ip4s.Port
import com.comcast.ip4s.host
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import lobster.circe.given
import lobster.desc.*
import org.http4s.BasicCredentials
import org.http4s.HttpRoutes
import org.http4s.Uri
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.client.websocket.WSFrame
import org.http4s.client.websocket.WSRequest
import org.http4s.dsl.io.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.headers.Authorization
import org.http4s.netty.client.NettyWSClientBuilder
import org.http4s.server.websocket.WebSocketBuilder2
import org.http4s.websocket.WebSocketFrame
import scala.concurrent.duration.*

class WsIntegrationTest extends munit.CatsEffectSuite {

  override def munitIOTimeout: Duration = 60.seconds

  private val portNumber: AtomicInteger = AtomicInteger(11_300)

  // ---- mock upstreams -------------------------------------------------------

  // A WS upstream node: replies to `eth_subscribe` with an ack + one notification,
  // and to any other single request with a one-shot result.
  private def wsUpstream(ws: WebSocketBuilder2[IO]): HttpRoutes[IO] =
    HttpRoutes.of[IO] { case _ -> Root / "rpc" =>
      ws.build { (in: Stream[IO, WebSocketFrame]) =>
        in.collect { case WebSocketFrame.Text(s, _) => s }.flatMap { s =>
          val json   = io.circe.parser.parse(s).getOrElse(Json.Null)
          val id     = json.hcursor.get[Json]("id").getOrElse(Json.Null)
          val method = json.hcursor.get[String]("method").getOrElse("")
          if method == "eth_subscribe" then
            val ack          = Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id, "result" -> "0xsub".asJson)
            val notification = Json.obj(
              "jsonrpc" -> "2.0".asJson,
              "method"  -> "eth_subscription".asJson,
              "params"  -> Json.obj("subscription" -> "0xsub".asJson, "result" -> Json.obj("number" -> "0x1".asJson))
            )
            Stream(WebSocketFrame.Text(ack.noSpaces), WebSocketFrame.Text(notification.noSpaces))
          else
            val resp = Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id, "result" -> "0xws".asJson)
            Stream(WebSocketFrame.Text(resp.noSpaces))
        }
      }
    }

  // An HTTP upstream node: replies to any JSON-RPC request with a fixed result.
  private def httpUpstream: HttpRoutes[IO] =
    HttpRoutes.of[IO] { case req @ POST -> Root / "rpc" =>
      given ParserMode = ParserMode.Lenient
      req.decode[RequestBody] { body =>
        val id = body.values.head.id match
          case RequestID.Num(v) => v.asJson
          case RequestID.Txt(v) => v.asJson
        Ok(Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id, "result" -> "0xhttp".asJson))
      }
    }

  private def serveWs(routes: WebSocketBuilder2[IO] => HttpRoutes[IO], port: Int) =
    EmberServerBuilder
      .default[IO]
      .withHost(host"0.0.0.0")
      .withPort(Port.fromInt(port).get)
      .withHttpWebSocketApp(wsb => routes(wsb).orNotFound)
      .build

  private def retry[A](io: IO[A], n: Int): IO[A] =
    io.handleErrorWith(e => if n > 0 then retry(io, n - 1).delayBy(300.millis) else IO.raiseError(e))

  // Full Lobster with a Switch: eth_subscribe/eth_unsubscribe -> WS upstream, else -> HTTP.
  private def fullStack =
    val wsPort      = portNumber.getAndIncrement()
    val httpPort    = portNumber.getAndIncrement()
    val adminPort   = Port.fromInt(portNumber.getAndIncrement()).get
    val lobsterPort = Port.fromInt(portNumber.getAndIncrement()).get
    val topology    = TopologyDesc(
      backends = Map(
        "ws"   -> RemoteDesc.WsEndpoint("ws", s"ws://localhost:$wsPort/rpc"),
        "http" -> RemoteDesc.HttpEndpoint("http", s"http://localhost:$httpPort/rpc")
      ),
      frontends = Map(
        "main" -> FrontendDesc(
          httpPath = Some(Uri.Path.unsafeFromString("/")),
          wsPath = Some(Uri.Path.unsafeFromString("/ws")),
          remote = RemoteDesc.Switch(
            remotes = List(
              SwitchBranch(RpcMethod("eth_subscribe"), RemoteDesc.Ref("ws")),
              SwitchBranch(RpcMethod("eth_unsubscribe"), RemoteDesc.Ref("ws"))
            ),
            default = RemoteDesc.Ref("http")
          )
        )
      )
    )
    for
      _ <- serveWs(wsUpstream, wsPort)
      _ <- Fixtures.serve(httpUpstream, httpPort)
      _ <- Lobster
        .of(LobsterDesc(remote = topology, port = lobsterPort, adminPort = adminPort, telemetry = Telemetry.Enabled.No))
        .background
      client  <- NettyWSClientBuilder[IO].withNioTransport.resource
      httpCli <- EmberClientBuilder.default[IO].build
      _       <- retry(
        httpCli.get(s"http://localhost:$adminPort/admin/probes/health")(r =>
          IO.raiseUnless(r.status.isSuccess)(new Exception("not healthy"))
        ),
        20
      ).toResource
    yield (client, lobsterPort.value)

  private def text(id: Int, method: String): String =
    Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id.asJson, "method" -> method.asJson).noSpaces

  // ---- acceptance criteria --------------------------------------------------

  test("1 & 2: WS client subscribes (notifications stream) and interleaves a query routed to HTTP") {
    fullStack.use { (client, lobsterPort) =>
      client.connectHighLevel(WSRequest(Uri.unsafeFromString(s"ws://localhost:$lobsterPort/ws"))).use { conn =>
        for
          _      <- conn.send(WSFrame.Text(text(1, "eth_subscribe")))
          _      <- conn.send(WSFrame.Text(text(2, "eth_blockNumber")))
          frames <- conn.receiveStream
            .collect { case WSFrame.Text(s, _) => s }
            .take(3)
            .compile
            .toList
            .timeout(30.seconds)
        yield
          val parsed = frames.flatMap(s => io.circe.parser.parse(s).toOption)
          // subscribe ack (id 1, result 0xsub)
          assert(
            parsed
              .exists(j => j.hcursor.get[Int]("id").contains(1) && j.hcursor.get[String]("result").contains("0xsub"))
          )
          // at least one notification (eth_subscription, no top-level id)
          assert(parsed.exists(j => j.hcursor.get[String]("method").contains("eth_subscription")))
          // interleaved query answered by the HTTP upstream (id 2, result 0xhttp)
          assert(
            parsed
              .exists(j => j.hcursor.get[Int]("id").contains(2) && j.hcursor.get[String]("result").contains("0xhttp"))
          )
      }
    }
  }

  test("3: a JSON-RPC batch frame over WS is rejected with -32600") {
    fullStack.use { (client, lobsterPort) =>
      client.connectHighLevel(WSRequest(Uri.unsafeFromString(s"ws://localhost:$lobsterPort/ws"))).use { conn =>
        val batch = Json.arr(
          io.circe.parser.parse(text(1, "eth_blockNumber")).toOption.get,
          io.circe.parser.parse(text(2, "eth_blockNumber")).toOption.get
        )
        for
          _     <- conn.send(WSFrame.Text(batch.noSpaces))
          frame <- conn.receiveStream
            .collect { case WSFrame.Text(s, _) => s }
            .head
            .compile
            .lastOrError
            .timeout(30.seconds)
        yield
          val json = io.circe.parser.parse(frame).toOption.get
          assertEquals(json.hcursor.downField("error").get[Int]("code"), Right(-32600))
      }
    }
  }

  // ── Auth: WS backend protected with Basic credentials ─────────────────────

  // Mock WS upstream that validates Basic auth on the HTTP upgrade request.
  // Returns 403 if the Authorization header is missing or wrong.
  private def wsUpstreamWithBasicAuth(
      expectedUser: String,
      expectedPass: String
  )(ws: WebSocketBuilder2[IO]): HttpRoutes[IO] =
    HttpRoutes.of[IO] { case req @ _ -> Root / "rpc" =>
      val authed = req.headers.get[Authorization].exists {
        case Authorization(BasicCredentials(`expectedUser`, `expectedPass`)) => true
        case _                                                               => false
      }
      if authed then
        ws.build { (in: Stream[IO, WebSocketFrame]) =>
          in.collect { case WebSocketFrame.Text(s, _) => s }.flatMap { s =>
            val json = io.circe.parser.parse(s).getOrElse(Json.Null)
            val id   = json.hcursor.get[Json]("id").getOrElse(Json.Null)
            val resp =
              Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id, "result" -> "0xauth-ok".asJson)
            Stream(WebSocketFrame.Text(resp.noSpaces))
          }
        }
      else Forbidden()
    }

  private def authStack(authToken: String) =
    val wsPort      = portNumber.getAndIncrement()
    val adminPort   = Port.fromInt(portNumber.getAndIncrement()).get
    val lobsterPort = Port.fromInt(portNumber.getAndIncrement()).get
    val topology    = TopologyDesc(
      backends = Map(
        "ws-node" -> RemoteDesc.WsEndpoint("ws-node", s"ws://localhost:$wsPort/rpc", authToken = authToken)
      ),
      frontends = Map(
        "main" -> FrontendDesc(
          wsPath = Some(Uri.Path.unsafeFromString("/ws")),
          remote = RemoteDesc.Ref("ws-node")
        )
      )
    )
    for
      _ <- serveWs(wsUpstreamWithBasicAuth("ethnode", "s3cr3t"), wsPort)
      _ <- Lobster
        .of(LobsterDesc(remote = topology, port = lobsterPort, adminPort = adminPort, telemetry = Telemetry.Enabled.No))
        .background
      client  <- NettyWSClientBuilder[IO].withNioTransport.resource
      httpCli <- EmberClientBuilder.default[IO].build
      _       <- retry(
        httpCli.get(s"http://localhost:$adminPort/admin/probes/health")(r =>
          IO.raiseUnless(r.status.isSuccess)(new Exception("not healthy"))
        ),
        20
      ).toResource
    yield (client, lobsterPort.value)

  test("4: WS backend with Basic auth — Lobster forwards credentials and request succeeds") {
    authStack("ZXRobm9kZTpzM2NyM3Q=").use { (client, lobsterPort) =>
      client.connectHighLevel(WSRequest(Uri.unsafeFromString(s"ws://localhost:$lobsterPort/ws"))).use { conn =>
        for
          _     <- conn.send(WSFrame.Text(text(1, "eth_blockNumber")))
          frame <- conn.receiveStream
            .collect { case WSFrame.Text(s, _) => s }
            .head
            .compile
            .lastOrError
            .timeout(30.seconds)
        yield
          val json = io.circe.parser.parse(frame).toOption.get
          assert(
            json.hcursor.get[String]("result").contains("0xauth-ok"),
            s"expected result 0xauth-ok, got: $json"
          )
      }
    }
  }

  test("5: WS backend with Basic auth — missing authToken yields Lobster error response") {
    authStack("").use { (client, lobsterPort) =>
      client.connectHighLevel(WSRequest(Uri.unsafeFromString(s"ws://localhost:$lobsterPort/ws"))).use { conn =>
        for
          _     <- conn.send(WSFrame.Text(text(1, "eth_blockNumber")))
          frame <- conn.receiveStream
            .collect { case WSFrame.Text(s, _) => s }
            .head
            .compile
            .lastOrError
            .timeout(30.seconds)
        yield
          val json = io.circe.parser.parse(frame).toOption.get
          assert(
            json.hcursor.downField("error").succeeded,
            s"expected error frame, got: $json"
          )
      }
    }
  }

  test("7: CheckJrpcWs marks a live WS backend healthy") {
    val wsPort      = portNumber.getAndIncrement()
    val adminPort   = Port.fromInt(portNumber.getAndIncrement()).get
    val lobsterPort = Port.fromInt(portNumber.getAndIncrement()).get
    val topology    = TopologyDesc(
      backends = Map(
        "ws" -> RemoteDesc.WsEndpoint(
          "ws",
          s"ws://localhost:$wsPort/rpc",
          healthDesc = HealthCheckDesc.Periodic(
            HealthCheckActionDesc.CheckJrpcWs(),
            period = 1.second
          )
        )
      ),
      frontends =
        Map("main" -> FrontendDesc(wsPath = Some(Uri.Path.unsafeFromString("/ws")), remote = RemoteDesc.Ref("ws")))
    )
    val setup = for
      _ <- serveWs(wsUpstream, wsPort)
      _ <- Lobster
        .of(LobsterDesc(remote = topology, port = lobsterPort, adminPort = adminPort, telemetry = Telemetry.Enabled.No))
        .background
      httpCli <- EmberClientBuilder.default[IO].build
    yield (httpCli, adminPort.value)

    setup.use { (httpCli, adminPort) =>
      retry(
        httpCli
          .get(s"http://localhost:$adminPort/admin/probes/health")(r => IO.pure(r.status.isSuccess))
          .map(ok => assert(ok)),
        25
      )
    }
  }
}
