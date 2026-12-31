// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.proxy

import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.syntax.all.*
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
import org.http4s.Method
import org.http4s.Request
import org.http4s.Uri
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.client.Client
import org.http4s.client.websocket.WSClient
import org.http4s.client.websocket.WSConnection
import org.http4s.client.websocket.WSConnectionHighLevel
import org.http4s.client.websocket.WSFrame
import org.http4s.client.websocket.WSRequest
import org.http4s.dsl.io.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.headers.Authorization
import org.http4s.server.websocket.WebSocketBuilder2
import org.http4s.websocket.WebSocketFrame
import org.typelevel.ci.CIString
import org.typelevel.otel4s.metrics.Meter
import org.typelevel.otel4s.sdk.testkit.metrics.MetricsTestkit
import scala.concurrent.duration.*

class WsIntegrationTest extends munit.CatsEffectSuite {

  override def munitIOTimeout: Duration = 60.seconds

  private val portNumber: AtomicInteger = AtomicInteger(11_300)

  /**
   * Connections of the mock WS node: opened since start, and open now.
   */
  final case class UpstreamStats(opened: Ref[IO, Int], open: Ref[IO, Int])

  private def reply(id: Json, result: Json): WebSocketFrame.Text =
    WebSocketFrame.Text(Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id, "result" -> result).noSpaces)

  private val bigPayload: String = "0x" + "ab" * 50_000

  private def bytes(part: String) = scodec.bits.ByteVector.view(part.getBytes("UTF-8"))

  private def fragmented(message: String, pause: FiniteDuration = 200.millis): Stream[IO, WebSocketFrame] =
    val third = message.length / 3
    val parts = List(message.take(third), message.slice(third, 2 * third), message.drop(2 * third))
    Stream(WebSocketFrame.Text(bytes(parts(0)), last = false)) ++
      Stream.sleep_[IO](pause) ++ Stream(WebSocketFrame.Continuation(bytes(parts(1)), last = false)) ++
      Stream.sleep_[IO](pause) ++ Stream(WebSocketFrame.Continuation(bytes(parts(2)), last = true))

  // A node that keeps subscriptions per connection, as real nodes do.
  private def wsUpstream(stats: UpstreamStats)(ws: WebSocketBuilder2[IO]): HttpRoutes[IO] =
    HttpRoutes.of[IO] { case _ -> Root / "rpc" =>
      ws.build { (in: Stream[IO, WebSocketFrame]) =>
        val connection =
          Resource.make(stats.opened.update(_ + 1) *> stats.open.update(_ + 1))(_ => stats.open.update(_ - 1))
        Stream.resource(connection) >> Stream.eval(IO.ref(Set.empty[String])).flatMap { subs =>
          in.collect { case WebSocketFrame.Text(s, _) => s }
            .evalMap { s =>
              val json   = io.circe.parser.parse(s).getOrElse(Json.Null)
              val id     = json.hcursor.get[Json]("id").getOrElse(Json.Null)
              val method = json.hcursor.get[String]("method").getOrElse("")
              method match
                case "eth_subscribe" =>
                  subs.modify(set => (set + s"0xsub${set.size + 1}", s"0xsub${set.size + 1}")).map { sub =>
                    val notification = Json.obj(
                      "jsonrpc" -> "2.0".asJson,
                      "method"  -> "eth_subscription".asJson,
                      "params" -> Json.obj("subscription" -> sub.asJson, "result" -> Json.obj("number" -> "0x1".asJson))
                    )
                    Stream(reply(id, sub.asJson), WebSocketFrame.Text(notification.noSpaces))
                  }
                case "eth_unsubscribe" =>
                  val sub = json.hcursor.downField("params").downArray.as[String].getOrElse("")
                  subs.modify(set => (set - sub, set.contains(sub))).map(found => Stream(reply(id, found.asJson)))
                // A large notification in 3 fragments, with pauses: other messages must not get in between.
                case "big_notify" =>
                  val notification = Json.obj(
                    "jsonrpc" -> "2.0".asJson,
                    "method"  -> "eth_subscription".asJson,
                    "params"  -> Json.obj("subscription" -> "0xbig".asJson, "result" -> bigPayload.asJson)
                  )
                  IO.pure(Stream(reply(id, "0xbig".asJson)) ++ fragmented(notification.noSpaces))
                case "big_call" | "big_cached" => IO.pure(fragmented(reply(id, bigPayload.asJson).str))
                case "late_id"                 =>
                  val oversized = s"""{"result":"${"a" * 120}","id":${id.noSpaces}}"""
                  val retry     = s""" {"result":"retry","id":${id.noSpaces}}"""
                  IO.pure(fragmented(oversized) ++ fragmented(retry, pause = 10.millis))
                case "big_call_slow" => IO.pure(fragmented(reply(id, bigPayload.asJson).str, pause = 600.millis))
                case "slow_call"     => IO.pure(Stream.sleep_[IO](1500.millis) ++ Stream(reply(id, "0xslow".asJson)))
                // Never answered, and does not block the node.
                case "never_call" => IO.pure(Stream.empty)
                // The first fragment of a response, then nothing.
                case "stall_call" =>
                  val start = s"""{"jsonrpc":"2.0","id":${id.noSpaces},"result":"0xab"""
                  IO.pure(Stream(WebSocketFrame.Text(bytes(start), last = false)) ++ Stream.never[IO])
                case "debug_drop" => IO.pure(Stream(WebSocketFrame.Close(1001, "going away").toOption.get))
                case _            => IO.pure(Stream(reply(id, "0xws".asJson)))
            }
            .flatMap(identity)
        }
      }
    }

  private def httpUpstream: HttpRoutes[IO] =
    HttpRoutes.of[IO] { case req @ POST -> Root / "rpc" =>
      given ParserMode = ParserMode.Lenient
      req.decode[RequestBody] { body =>
        val replies =
          body.toList.map(r => Json.obj("jsonrpc" -> "2.0".asJson, "id" -> r.id.asJson, "result" -> "0xhttp".asJson))
        Ok(if body.shape == Shape.Single then replies.head else Json.arr(replies*))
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

  private def eventually(check: IO[Boolean]): IO[Unit] =
    retry(check.flatMap(ok => IO.raiseUnless(ok)(Exception("condition not reached"))), 30)

  final case class Stack(ws: WSClient[IO], http: Client[IO], lobsterPort: Int, upstream: UpstreamStats):
    private val request = WSRequest(Uri.unsafeFromString(s"ws://localhost:$lobsterPort/ws"))

    def connect: Resource[IO, WSConnectionHighLevel[IO]] = ws.connectHighLevel(request)

    // The JDK client cannot send back a 1012 or 1013 close frame, which the high-level connection does.
    def connectLowLevel: Resource[IO, WSConnection[IO]] = ws.connect(request)

  private def wsRoutes(methods: String*): List[SwitchBranch] =
    methods.toList.map(m => SwitchBranch(RpcMethod(m), RemoteDesc.Ref("ws")))

  private def fullStack(
      maxWsClients: Int = 10_000,
      default: RemoteDesc = RemoteDesc.Ref("http"),
      wsTimeout: Option[FiniteDuration] = None,
      bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default,
      wrap: RemoteDesc => RemoteDesc = identity,
      meter: Meter[IO] = Meter.noop[IO],
      exposeUpstreamHeader: Boolean = false
  ): Resource[IO, Stack] =
    val wsPort      = portNumber.getAndIncrement()
    val httpPort    = portNumber.getAndIncrement()
    val adminPort   = Port.fromInt(portNumber.getAndIncrement()).get
    val lobsterPort = Port.fromInt(portNumber.getAndIncrement()).get
    val topology    = TopologyDesc(
      stores = Map("ws-memory" -> StoreDesc(StoreStrategyDesc.Memory(16L * 1024 * 1024))),
      backends = Map(
        "ws"   -> RemoteDesc.WsEndpoint("ws", s"ws://localhost:$wsPort/rpc", timeout = wsTimeout),
        "http" -> RemoteDesc.HttpEndpoint("http", s"http://localhost:$httpPort/rpc")
      ),
      frontends = Map(
        "main" -> FrontendDesc(
          httpPath = Some(Uri.Path.unsafeFromString("/")),
          wsPath = Some(Uri.Path.unsafeFromString("/ws")),
          remote = wrap(
            RemoteDesc.Switch(
              name = "router",
              remotes = wsRoutes(
                "eth_subscribe",
                "eth_unsubscribe",
                "eth_chainId",
                "debug_drop",
                "big_notify",
                "big_call",
                "big_call_slow",
                "slow_call",
                "stall_call",
                "never_call"
              ) :+ SwitchBranch(
                RpcMethod("big_cached"),
                RemoteDesc.Cache(
                  RemoteDesc.Ref("ws"),
                  1.minute,
                  "ws-cache",
                  "ws-memory"
                )
              ) :+ SwitchBranch(RpcMethod("eth_gasPrice"), RemoteDesc.Ref("http")),
              default = default
            )
          )
        )
      )
    )
    for
      stats   <- (IO.ref(0), IO.ref(0)).mapN(UpstreamStats.apply).toResource
      _       <- serveWs(wsUpstream(stats), wsPort)
      _       <- Fixtures.serve(httpUpstream, httpPort)
      remotes <- MultiInterpreter(Meter.noop[IO], bufferLimit).runA(topology)
      _       <- LobsterServer.multiEntrypoint(
        host"0.0.0.0",
        lobsterPort,
        remotes,
        ParserMode.Strict,
        meter,
        maxWsClients = maxWsClients,
        exposeUpstreamHeader = exposeUpstreamHeader
      )
      _       <- LobsterServer.multiAdmin(host"0.0.0.0", adminPort, remotes)
      ws      <- LobsterWsClient.of()
      httpCli <- EmberClientBuilder.default[IO].build
      _       <- retry(
        httpCli.get(s"http://localhost:$adminPort/admin/probes/health")(r =>
          IO.raiseUnless(r.status.isSuccess)(new Exception("not healthy"))
        ),
        20
      ).toResource
    yield Stack(ws, httpCli, lobsterPort.value, stats)

  private def rpc(id: Int, method: String, params: Json*): String =
    Json
      .obj("jsonrpc" -> "2.0".asJson, "id" -> id.asJson, "method" -> method.asJson, "params" -> Json.arr(params*))
      .noSpaces

  private def receive(conn: WSConnectionHighLevel[IO], n: Int): IO[List[Json]] =
    conn.receiveStream
      .collect { case WSFrame.Text(s, _) => io.circe.parser.parse(s).toOption.get }
      .take(n.toLong)
      .compile
      .toList
      .timeout(30.seconds)

  private def call(conn: WSConnectionHighLevel[IO], frame: String): IO[Json] =
    conn.send(WSFrame.Text(frame)) *> receive(conn, 1).map(_.head)

  private def resultOf(json: Json): Option[Json] = json.hcursor.downField("result").focus

  private def hasId(id: Int)(json: Json): Boolean = json.hcursor.get[Int]("id").contains(id)

  test("a subscription streams notifications while other calls of the client go to HTTP") {
    fullStack(exposeUpstreamHeader = true).use { stack =>
      stack.connect.use { conn =>
        for
          _      <- conn.send(WSFrame.Text(rpc(1, "eth_subscribe", "newHeads".asJson)))
          _      <- conn.send(WSFrame.Text(rpc(2, "eth_blockNumber")))
          frames <- receive(conn, 3)
        yield
          assert(frames.forall(_.hcursor.downField("__metadata").focus.isEmpty))
          assert(frames.exists(j => hasId(1)(j) && resultOf(j).contains("0xsub1".asJson)), frames)
          assert(frames.exists(j => hasId(2)(j) && resultOf(j).contains("0xhttp".asJson)), frames)
          val ack          = frames.indexWhere(hasId(1))
          val notification =
            frames.indexWhere(_.hcursor.downField("params").get[String]("subscription").contains("0xsub1"))
          assert(notification >= 0, frames)
          assert(ack < notification, s"the ack must come before the first notification: $frames")
      }
    }
  }

  test("eth_unsubscribe reaches the upstream connection that holds the subscription") {
    fullStack().use { stack =>
      stack.connect.use { conn =>
        for
          _     <- conn.send(WSFrame.Text(rpc(1, "eth_subscribe", "newHeads".asJson)))
          _     <- receive(conn, 2)
          unsub <- call(conn, rpc(2, "eth_unsubscribe", "0xsub1".asJson))
        yield assertEquals(resultOf(unsub), Some(true.asJson))
      }
    }
  }

  test("each client has one upstream connection, closed with the client") {
    fullStack().use { stack =>
      val calls = stack.connect.use { conn =>
        (1 to 3).toList.traverse(i => call(conn, rpc(i, "eth_chainId"))).map { answers =>
          assert(answers.forall(j => resultOf(j).contains("0xws".asJson)), answers)
        }
      }
      for
        _      <- calls
        _      <- calls
        opened <- stack.upstream.opened.get
        _      <- eventually(stack.upstream.open.get.map(_ == 0))
      yield assertEquals(opened, 2)
    }
  }

  private def closeCode(conn: WSConnection[IO]): IO[Int] =
    conn.receiveStream
      .collectFirst { case close: WSFrame.Close => close.statusCode }
      .compile
      .lastOrError
      .timeout(30.seconds)

  test("an upstream drop closes the client with 1012") {
    fullStack().use { stack =>
      stack.connectLowLevel.use { conn =>
        for
          _    <- conn.send(WSFrame.Text(rpc(1, "eth_subscribe", "newHeads".asJson)))
          _    <- conn.send(WSFrame.Text(rpc(2, "debug_drop")))
          code <- closeCode(conn)
        yield assertEquals(code, WsCloseCode.ServiceRestart)
      }
    }
  }

  test("a closed connection records its duration and notifications, by close reason") {
    MetricsTestkit.inMemory[IO]().use { testkit =>
      val collect = testkit.collectMetrics.map(_.toList)
      for
        meter <- testkit.meterProvider.get("test")
        open  <- fullStack(meter = meter).use { stack =>
          val subscribed = stack.connect.use { conn =>
            conn.send(WSFrame.Text(rpc(1, "eth_subscribe", "newHeads".asJson))) *> receive(conn, 2) *>
              collect.map(MetricsProbe.gaugePoints(_, "lobster_ws_clients"))
          }
          val dropped = stack.connectLowLevel.use { conn =>
            conn.send(WSFrame.Text(rpc(1, "debug_drop"))) *> closeCode(conn)
          }
          val closed = collect.map(MetricsProbe.histogramPoints(_, "lobster_ws_connection_duration").map(_.value).sum)
          subscribed <* dropped <* eventually(closed.map(_ == 2))
        }
        metrics <- collect
      yield
        assertEquals(open.map(_.value).sum, 1L, open)
        assert(open.forall(_.attributes.contains("user_agent.name")), open)
        val durations = MetricsProbe.histogramPoints(metrics, "lobster_ws_connection_duration")
        assertEquals(
          durations.map(p => p.attributes("close_reason") -> p.value).toMap,
          Map("client" -> 1L, "upstream" -> 1L)
        )
        val sent = MetricsProbe.histogramSums(metrics, "lobster_ws_connection_notifications")
        assertEquals(sent.collect { case (a, sum) if a("close_reason") == "client" => sum }, List(1.0))
        val gauge = MetricsProbe.gaugePoints(metrics, "lobster_ws_clients")
        assertEquals(gauge.map(_.value).sum, 0L, gauge)
    }
  }

  test("a fragmented notification reaches the client whole while another answer is ready") {
    fullStack().use { stack =>
      stack.connect.use { conn =>
        for
          _      <- conn.send(WSFrame.Text(rpc(1, "big_notify")))
          _      <- IO.sleep(100.millis) *> conn.send(WSFrame.Text(rpc(2, "eth_blockNumber")))
          frames <- receive(conn, 3)
        yield
          assert(frames.exists(j => hasId(2)(j) && resultOf(j).contains("0xhttp".asJson)), frames)
          val notification = frames.find(_.hcursor.downField("method").succeeded)
          assertEquals(
            notification.flatMap(_.hcursor.downField("params").get[String]("result").toOption),
            Some(bigPayload)
          )
      }
    }
  }

  test("a fragmented response with an early ID streams beyond the prefix limit") {
    fullStack(bufferLimit = ResponseBufferLimit.fromBytes(64).fold(fail(_), identity)).use { stack =>
      stack.connect.use { conn =>
        call(conn, rpc(9, "big_call")).map { answer =>
          assert(hasId(9)(answer), answer)
          assertEquals(resultOf(answer), Some(bigPayload.asJson))
        }
      }
    }
  }

  test("an oversized fragmented ID-last response is drained before the next message") {
    val limit = ResponseBufferLimit.fromBytes(64).fold(fail(_), identity)
    fullStack(default = RemoteDesc.Ref("ws"), bufferLimit = limit).use { stack =>
      stack.connect.use { conn =>
        call(conn, rpc(9, "late_id")).map { answer =>
          assert(hasId(9)(answer), answer)
          assertEquals(resultOf(answer), Some("retry".asJson))
        }
      }
    }
  }

  test("a client notification (no id) gets no answer, as on a node") {
    fullStack().use { stack =>
      stack.connect.use { conn =>
        // The heartbeat that @solana/web3.js sends every 5 s.
        val ping = """{"jsonrpc":"2.0","method":"ping","params":null}"""
        for
          _      <- conn.send(WSFrame.Text(ping))
          silent <- receive(conn, 1).timeout(1.second).attempt
          answer <- call(conn, rpc(1, "eth_chainId"))
        yield
          assert(silent.isLeft, s"expected no answer to a notification, got: $silent")
          assertEquals(resultOf(answer), Some("0xws".asJson))
      }
    }
  }

  test("a late response after a timeout does not reach a later request with the same id") {
    fullStack(wsTimeout = Some(1.second)).use { stack =>
      stack.connect.use { conn =>
        for
          timedOut <- call(conn, rpc(1, "slow_call"))
          reused   <- call(conn, rpc(1, "eth_chainId"))
        yield
          assert(timedOut.hcursor.downField("error").succeeded, timedOut)
          assertEquals(resultOf(reused), Some("0xws".asJson))
      }
    }
  }

  test("a Switch with a Deny default allows only its branches, over WebSocket") {
    fullStack(default = RemoteDesc.Deny("blocked")).use { stack =>
      stack.connect.use { conn =>
        for
          denied <- call(conn, rpc(1, "eth_blockNumber"))
          ws     <- call(conn, rpc(2, "eth_chainId"))
          http   <- call(conn, rpc(3, "eth_gasPrice"))
        yield
          assertEquals(denied.hcursor.downField("error").get[Int]("code"), Right(JrpcErrors.MethodNotFound))
          assert(hasId(1)(denied), denied)
          assertEquals(resultOf(ws), Some("0xws".asJson))
          assertEquals(resultOf(http), Some("0xhttp".asJson))
      }
    }
  }

  test("a Switch with a Deny default allows only its branches, over HTTP") {
    fullStack(default = RemoteDesc.Deny("blocked")).use { stack =>
      def post(frame: String): IO[Json] =
        stack.http.expect[Json](
          Request[IO](Method.POST, Uri.unsafeFromString(s"http://localhost:${stack.lobsterPort}/"))
            .withEntity(io.circe.parser.parse(frame).toOption.get)
        )
      for
        denied <- post(rpc(1, "eth_blockNumber"))
        ws     <- post(rpc(2, "eth_chainId"))
        http   <- post(rpc(3, "eth_gasPrice"))
        batch  <- postBatch(stack, rpc(4, "eth_blockNumber"), rpc(5, "eth_chainId"), rpc(6, "eth_gasPrice"))
      yield
        assertEquals(denied.hcursor.downField("error").get[Int]("code"), Right(JrpcErrors.MethodNotFound))
        assert(hasId(1)(denied), denied)
        assertEquals(resultOf(ws), Some("0xws".asJson))
        assertEquals(resultOf(http), Some("0xhttp".asJson))
        val byId = batchItems(batch)
        assertEquals(
          byId.get(4).flatMap(_.hcursor.downField("error").get[Int]("code").toOption),
          Some(JrpcErrors.MethodNotFound)
        )
        assertEquals(byId.get(5).flatMap(resultOf), Some("0xws".asJson))
        assertEquals(byId.get(6).flatMap(resultOf), Some("0xhttp".asJson))
    }
  }

  test("a node that stops in the middle of a message closes the client with 1012") {
    fullStack(wsTimeout = Some(1.second)).use { stack =>
      stack.connectLowLevel.use { conn =>
        conn.send(WSFrame.Text(rpc(1, "stall_call"))) *> closeCode(conn).map(
          assertEquals(_, WsCloseCode.ServiceRestart)
        )
      }
    }
  }

  test("a cache hit reaches the client whole, with the id of the client") {
    fullStack().use { stack =>
      stack.connect.use { conn =>
        for
          miss <- call(conn, rpc(9, "big_cached"))
          hit  <- call(conn, rpc(10, "big_cached"))
        yield
          assert(hasId(9)(miss) && hasId(10)(hit), s"${miss.hcursor.get[Int]("id")} ${hit.hcursor.get[Int]("id")}")
          assertEquals(resultOf(hit), Some(bigPayload.asJson))
          assertEquals(miss.hcursor.downField("__metadata").focus, None)
          assertEquals(hit.hcursor.downField("__metadata").focus, None)
      }
    }
  }

  test("an HTTP batch to a WebSocket remote keeps each response whole") {
    fullStack(wsTimeout = Some(1.second)).use { stack =>
      // The timeout of call 2 falls while call 1 streams its fragments (at 0, 0.6 and 1.2 s).
      val batch = s"[${rpc(1, "big_call_slow")},${rpc(2, "never_call")}]"
      stack.http
        .run(
          Request[IO](Method.POST, Uri.unsafeFromString(s"http://localhost:${stack.lobsterPort}/"))
            .withEntity(io.circe.parser.parse(batch).toOption.get)
        )
        .use(_.bodyText.compile.string)
        .map { body =>
          val items = io.circe.parser.parse(body).flatMap(_.as[List[Json]])
          assert(items.isRight, s"invalid JSON: ${body.take(300)}")
          val byId = items.toOption.get.map(j => j.hcursor.get[Int]("id").toOption -> j).toMap
          assertEquals(byId.get(Some(1)).flatMap(resultOf), Some(bigPayload.asJson))
          assert(byId.get(Some(2)).exists(_.hcursor.downField("error").succeeded), body.take(300))
        }
    }
  }

  private def postBatch(stack: Stack, calls: String*): IO[String] =
    stack.http
      .run(
        Request[IO](Method.POST, Uri.unsafeFromString(s"http://localhost:${stack.lobsterPort}/"))
          .withEntity(io.circe.parser.parse(calls.mkString("[", ",", "]")).toOption.get)
      )
      .use(_.bodyText.compile.string)
      .timeout(20.seconds)

  private def batchItems(body: String): Map[Int, Json] =
    val items = io.circe.parser.parse(body).flatMap(_.as[List[Json]])
    assert(items.isRight, s"invalid JSON: ${body.take(300)}")
    items.toOption.get.flatMap(j => j.hcursor.get[Int]("id").toOption.map(_ -> j)).toMap

  test("an HTTP batch with two fragmented responses keeps both whole") {
    fullStack(wsTimeout = Some(2.seconds)).use { stack =>
      postBatch(stack, rpc(1, "big_call_slow"), rpc(2, "big_call")).map { body =>
        val byId = batchItems(body)
        assertEquals(byId.get(1).flatMap(resultOf), Some(bigPayload.asJson))
        assertEquals(byId.get(2).flatMap(resultOf), Some(bigPayload.asJson))
      }
    }
  }

  test("a mixed HTTP batch of 23 calls to a WebSocket remote is valid JSON with every id") {
    fullStack(wsTimeout = Some(2.seconds)).use { stack =>
      val small = (1 to 20).map(i => rpc(i, "eth_chainId"))
      val calls = small ++ Seq(rpc(21, "big_call_slow"), rpc(22, "big_call"), rpc(23, "never_call"))
      postBatch(stack, calls*).map { body =>
        val byId = batchItems(body)
        assertEquals(byId.keySet, (1 to 23).toSet)
        assert((1 to 20).forall(i => byId.get(i).flatMap(resultOf).contains("0xws".asJson)), body.take(300))
        assertEquals(byId.get(21).flatMap(resultOf), Some(bigPayload.asJson))
        assertEquals(byId.get(22).flatMap(resultOf), Some(bigPayload.asJson))
        assert(byId.get(23).exists(_.hcursor.downField("error").succeeded))
      }
    }
  }

  test("an HTTP batch ends when the node stops in the middle of a response") {
    fullStack(wsTimeout = Some(1.second)).use { stack =>
      postBatch(stack, rpc(1, "stall_call"), rpc(2, "eth_chainId")).attempt.map { result =>
        assert(!result.left.exists(_.isInstanceOf[java.util.concurrent.TimeoutException]), s"the request hung: $result")
      }
    }
  }

  private def filtered(mode: MethodFilterMode, methods: String*): RemoteDesc => RemoteDesc =
    remote => RemoteDesc.MethodFilter("filter", remote, mode, methods.toList)

  private def codeOf(json: Json): Option[Int] = json.hcursor.downField("error").get[Int]("code").toOption

  private def postOne(stack: Stack, frame: String): IO[Json] =
    stack.http.expect[Json](
      Request[IO](Method.POST, Uri.unsafeFromString(s"http://localhost:${stack.lobsterPort}/"))
        .withEntity(io.circe.parser.parse(frame).toOption.get)
    )

  test("a MethodFilter in Deny mode refuses its methods, over WebSocket") {
    fullStack(wrap = filtered(MethodFilterMode.Deny, "eth_gasPrice", "debug_.*")).use { stack =>
      stack.connect.use { conn =>
        for
          denied  <- call(conn, rpc(1, "eth_gasPrice"))
          pattern <- call(conn, rpc(2, "debug_drop"))
          allowed <- call(conn, rpc(3, "eth_chainId"))
          _       <- conn.send(WSFrame.Text(rpc(4, "eth_subscribe", "newHeads".asJson)))
          sub     <- receive(conn, 2)
        yield
          assertEquals(codeOf(denied), Some(JrpcErrors.MethodNotFound))
          assertEquals(codeOf(pattern), Some(JrpcErrors.MethodNotFound))
          assertEquals(resultOf(allowed), Some("0xws".asJson))
          assert(sub.exists(_.hcursor.downField("method").succeeded), s"expected a notification: $sub")
      }
    }
  }

  test("a MethodFilter in Deny mode refuses its methods, over HTTP") {
    fullStack(wrap = filtered(MethodFilterMode.Deny, "eth_gasPrice", "debug_.*")).use { stack =>
      for
        denied  <- postOne(stack, rpc(1, "eth_gasPrice"))
        allowed <- postOne(stack, rpc(2, "eth_chainId"))
        batch   <- postBatch(stack, rpc(3, "eth_gasPrice"), rpc(4, "eth_chainId"), rpc(5, "eth_blockNumber"))
      yield
        assertEquals(codeOf(denied), Some(JrpcErrors.MethodNotFound))
        assertEquals(resultOf(allowed), Some("0xws".asJson))
        val byId = batchItems(batch)
        assertEquals(byId.get(3).flatMap(codeOf), Some(JrpcErrors.MethodNotFound))
        assertEquals(byId.get(4).flatMap(resultOf), Some("0xws".asJson))
        assertEquals(byId.get(5).flatMap(resultOf), Some("0xhttp".asJson))
    }
  }

  test("a MethodFilter in Allow mode lets only its methods through, over WebSocket") {
    fullStack(wrap = filtered(MethodFilterMode.Allow, "eth_chainId", "eth_(un)?subscribe")).use { stack =>
      stack.connect.use { conn =>
        for
          denied  <- call(conn, rpc(1, "eth_gasPrice"))
          allowed <- call(conn, rpc(2, "eth_chainId"))
          _       <- conn.send(WSFrame.Text(rpc(3, "eth_subscribe", "newHeads".asJson)))
          _       <- receive(conn, 2)
          unsub   <- call(conn, rpc(4, "eth_unsubscribe", "0xsub1".asJson))
        yield
          assertEquals(codeOf(denied), Some(JrpcErrors.MethodNotFound))
          assertEquals(resultOf(allowed), Some("0xws".asJson))
          assertEquals(resultOf(unsub), Some(true.asJson))
      }
    }
  }

  test("a MethodFilter in Allow mode lets only its methods through, over HTTP") {
    fullStack(wrap = filtered(MethodFilterMode.Allow, "eth_chainId", "eth_(un)?subscribe")).use { stack =>
      for
        denied  <- postOne(stack, rpc(1, "eth_gasPrice"))
        allowed <- postOne(stack, rpc(2, "eth_chainId"))
        batch   <- postBatch(stack, rpc(3, "eth_gasPrice"), rpc(4, "eth_chainId"))
      yield
        assertEquals(codeOf(denied), Some(JrpcErrors.MethodNotFound))
        assertEquals(resultOf(allowed), Some("0xws".asJson))
        val byId = batchItems(batch)
        assertEquals(byId.get(3).flatMap(codeOf), Some(JrpcErrors.MethodNotFound))
        assertEquals(byId.get(4).flatMap(resultOf), Some("0xws".asJson))
    }
  }

  test("a batch is rejected with -32600 and the connection stays open") {
    fullStack().use { stack =>
      stack.connect.use { conn =>
        val batch = s"[${rpc(1, "eth_blockNumber")},${rpc(2, "eth_chainId")}]"
        for
          rejected <- call(conn, batch)
          ok       <- call(conn, rpc(3, "eth_chainId"))
        yield
          assertEquals(rejected.hcursor.downField("error").get[Int]("code"), Right(JrpcErrors.InvalidRequest))
          assertEquals(resultOf(ok), Some("0xws".asJson))
      }
    }
  }

  test("an invalid frame is answered with a JSON-RPC error and the connection stays open") {
    fullStack().use { stack =>
      stack.connect.use { conn =>
        for
          parse    <- call(conn, "not json")
          noMethod <- call(conn, """{"jsonrpc":"2.0","params":[]}""")
          ok       <- call(conn, rpc(1, "eth_chainId"))
        yield
          assertEquals(parse.hcursor.downField("error").get[Int]("code"), Right(JrpcErrors.ParseError))
          assertEquals(noMethod.hcursor.downField("error").get[Int]("code"), Right(JrpcErrors.InvalidRequest))
          assertEquals(resultOf(ok), Some("0xws".asJson))
      }
    }
  }

  test("a client over maxClients is closed with 1013") {
    fullStack(maxWsClients = 1).use { stack =>
      stack.connect.use { first =>
        for
          _     <- call(first, rpc(1, "eth_chainId"))
          code  <- stack.connectLowLevel.use(closeCode)
          still <- call(first, rpc(2, "eth_chainId"))
        yield
          assertEquals(code, WsCloseCode.TryAgainLater)
          assertEquals(resultOf(still), Some("0xws".asJson))
      }
    }
  }

  test("an HTTP client can call a WebSocket remote, but not subscribe") {
    fullStack(exposeUpstreamHeader = true).use { stack =>
      def post(frame: String, upstream: Option[String]): IO[Json] =
        val request = Request[IO](Method.POST, Uri.unsafeFromString(s"http://localhost:${stack.lobsterPort}/"))
          .withEntity(io.circe.parser.parse(frame).toOption.get)
        stack.http.run(request).use { response =>
          assert(response.status.isSuccess)
          assertEquals(response.headers.get(CIString("X-Lobster-Upstream")).map(_.head.value), upstream)
          response.as[Json]
        }
      for
        plain <- post(rpc(1, "eth_chainId"), Some("ws"))
        sub   <- post(rpc(2, "eth_subscribe", "newHeads".asJson), None)
      yield
        assertEquals(resultOf(plain), Some("0xws".asJson))
        assertEquals(sub.hcursor.downField("error").get[Int]("code"), Right(JrpcErrors.InvalidRequest))
    }
  }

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
          in.collect { case WebSocketFrame.Text(s, _) => s }.map { s =>
            val json = io.circe.parser.parse(s).getOrElse(Json.Null)
            reply(json.hcursor.get[Json]("id").getOrElse(Json.Null), "0xauth-ok".asJson)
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
      client  <- LobsterWsClient.of()
      httpCli <- EmberClientBuilder.default[IO].build
      _       <- retry(
        httpCli.get(s"http://localhost:$adminPort/admin/probes/health")(r =>
          IO.raiseUnless(r.status.isSuccess)(new Exception("not healthy"))
        ),
        20
      ).toResource
    yield (client, lobsterPort.value)

  test("WS backend with Basic auth — Lobster forwards credentials and request succeeds") {
    authStack("Basic ZXRobm9kZTpzM2NyM3Q=").use { (client, lobsterPort) =>
      client.connectHighLevel(WSRequest(Uri.unsafeFromString(s"ws://localhost:$lobsterPort/ws"))).use { conn =>
        call(conn, rpc(1, "eth_blockNumber")).map { json =>
          assertEquals(resultOf(json), Some("0xauth-ok".asJson), json)
        }
      }
    }
  }

  test("WS backend with Basic auth — missing authToken yields Lobster error response") {
    authStack("").use { (client, lobsterPort) =>
      client.connectHighLevel(WSRequest(Uri.unsafeFromString(s"ws://localhost:$lobsterPort/ws"))).use { conn =>
        call(conn, rpc(1, "eth_blockNumber")).map { json =>
          assert(json.hcursor.downField("error").succeeded, s"expected error frame, got: $json")
        }
      }
    }
  }

  test("numeric string id is preserved over WS, HTTP-via-WS, and cache hit") {
    fullStack().use { stack =>
      stack.connect.use { conn =>
        val wsReq =
          Json.obj("jsonrpc" -> "2.0".asJson, "id" -> "522".asJson, "method" -> "eth_subscribe".asJson).noSpaces
        val httpReq =
          Json.obj("jsonrpc" -> "2.0".asJson, "id" -> "522".asJson, "method" -> "eth_blockNumber".asJson).noSpaces
        val cacheHitReq =
          Json.obj("jsonrpc" -> "2.0".asJson, "id" -> "522".asJson, "method" -> "big_cached".asJson).noSpaces
        for
          _        <- conn.send(WSFrame.Text(wsReq))
          wsFrames <- receive(conn, 2)
          wsAck = wsFrames.find(_.hcursor.downField("id").succeeded).get
          httpResp  <- call(conn, httpReq)
          cacheWarm <- call(conn, rpc(1, "big_cached"))
          cacheHit  <- call(conn, cacheHitReq)
        yield
          assertEquals(wsAck.hcursor.downField("id").focus, Some(Json.fromString("522")))
          assertEquals(httpResp.hcursor.downField("id").focus, Some(Json.fromString("522")))
          assertEquals(cacheWarm.hcursor.downField("id").focus, Some(Json.fromInt(1)))
          assertEquals(cacheHit.hcursor.downField("id").focus, Some(Json.fromString("522")))
      }
    }
  }

  test("CheckJrpcWs marks a live WS backend healthy") {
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
      stats <- (IO.ref(0), IO.ref(0)).mapN(UpstreamStats.apply).toResource
      _     <- serveWs(wsUpstream(stats), wsPort)
      _     <- Lobster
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
