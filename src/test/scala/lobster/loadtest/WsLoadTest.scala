// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.loadtest

import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.Stream
import fs2.io.net.SocketOption
import io.circe.Json
import io.circe.syntax.*
import lobster.*
import lobster.desc.*
import org.http4s.HttpRoutes
import org.http4s.Uri
import org.http4s.client.websocket.WSClient
import org.http4s.client.websocket.WSFrame
import org.http4s.client.websocket.WSRequest
import org.http4s.dsl.io.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.websocket.WebSocketBuilder2
import org.http4s.websocket.WebSocketFrame
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

/**
 * Local-only WebSocket load test. Use it to compare the WebSocket path before and after a change.
 *
 * A mock node pushes notifications as fast as the socket accepts them; clients go through
 * Lobster (`Switch` → `WsRemote`). Each scenario runs once to warm up, then 3 times; the median
 * is printed.
 */
class WsLoadTest extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 10.minutes

  private val nodePort    = 19183
  private val lobsterPort = port"19184"

  private def notification(payload: String): String =
    Json
      .obj(
        "jsonrpc" -> "2.0".asJson,
        "method"  -> "eth_subscription".asJson,
        "params"  -> Json.obj("subscription" -> "0x1".asJson, "result" -> payload.asJson)
      )
      .noSpaces

  // `bench_subscribe [count, size]`: an ack, then `count` notifications of `size` bytes.
  private def node(ws: WebSocketBuilder2[IO]): HttpRoutes[IO] =
    HttpRoutes.of[IO] { case _ -> Root / "rpc" =>
      ws.build { (in: Stream[IO, WebSocketFrame]) =>
        in.collect { case WebSocketFrame.Text(s, _) => io.circe.parser.parse(s).getOrElse(Json.Null) }.flatMap { json =>
          val id     = json.hcursor.get[Json]("id").getOrElse(Json.Null)
          val params = json.hcursor.downField("params")
          val reply  =
            (r: Json) => WebSocketFrame.Text(Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id, "result" -> r).noSpaces)
          json.hcursor.get[String]("method").getOrElse("") match
            case "bench_subscribe" =>
              val count = params.downN(0).as[Int].getOrElse(0)
              val text  = notification("a" * params.downN(1).as[Int].getOrElse(0))
              Stream.emit(reply("0x1".asJson)) ++ Stream.constant(WebSocketFrame.Text(text)).take(count.toLong)
            case _ => Stream.emit(reply("0x1".asJson))
        }
      }
    }

  private val stack: Resource[IO, WSClient[IO]] =
    val topology = TopologyDesc(
      backends = Map("ws" -> RemoteDesc.WsEndpoint("ws", s"ws://localhost:$nodePort/rpc")),
      frontends = Map(
        "main" -> FrontendDesc(
          wsPath = Some(Uri.Path.unsafeFromString("/ws")),
          remote = RemoteDesc.Switch(
            name = "router",
            remotes = List(SwitchBranch(RpcMethod("bench_subscribe"), RemoteDesc.Ref("ws"))),
            default = RemoteDesc.Ref("ws")
          )
        )
      )
    )
    for
      _ <- EmberServerBuilder
        .default[IO]
        .withPort(Port.fromInt(nodePort).get)
        .withAdditionalSocketOptions(List(SocketOption.noDelay(true)))
        .withHttpWebSocketApp(ws => node(ws).orNotFound)
        .build
      remotes <- MultiInterpreter(Meter.noop[IO], CacheDesc(maxBytes = 1024L)).runA(topology)
      _       <- LobsterServer.multiEntrypoint(host"0.0.0.0", lobsterPort, remotes, ParserMode.Strict, Meter.noop[IO])
      client  <- LobsterWsClient.of()
    yield client

  private def rpc(id: Int, method: String, params: Json*): String =
    Json
      .obj("jsonrpc" -> "2.0".asJson, "id" -> id.asJson, "method" -> method.asJson, "params" -> Json.arr(params*))
      .noSpaces

  private def connect(client: WSClient[IO]) =
    client.connectHighLevel(WSRequest(Uri.unsafeFromString(s"ws://localhost:${lobsterPort.value}/ws")))

  // Time for `clients` clients to receive `count` notifications of `size` bytes each.
  private def notifications(client: WSClient[IO], clients: Int, count: Int, size: Int): IO[FiniteDuration] =
    (1 to clients).toList
      .parTraverse_ { _ =>
        connect(client).use { conn =>
          conn.send(WSFrame.Text(rpc(1, "bench_subscribe", count.asJson, size.asJson))) *>
            conn.receiveStream.take(count.toLong + 1).compile.drain
        }
      }
      .timed
      .map(_._1)

  // Latency of `calls` sequential calls per client.
  private def calls(client: WSClient[IO], clients: Int, calls: Int): IO[(FiniteDuration, List[FiniteDuration])] =
    (1 to clients).toList
      .parTraverse { _ =>
        connect(client).use { conn =>
          (1 to calls).toList.traverse(i =>
            (conn.send(WSFrame.Text(rpc(i, "eth_chainId"))) *> conn.receiveStream.take(1).compile.drain).timed.map(_._1)
          )
        }
      }
      .timed
      .map((total, latencies) => (total, latencies.flatten.sorted))

  private def median[A](runs: List[A])(using Ordering[A]): A = runs.sorted.apply(runs.size / 2)

  private def measure[A](warmup: IO[A], runs: Int = 3): IO[List[A]] =
    warmup *> (1 to runs).toList.traverse(_ => warmup)

  test("ws: notification throughput, latency".tag(munit.Tag("loadtest"))) {
    stack.use { client =>
      for
        small  <- measure(notifications(client, clients = 50, count = 2000, size = 1024))
        large  <- measure(notifications(client, clients = 10, count = 20, size = 1024 * 1024))
        timing <- measure(calls(client, clients = 50, calls = 500))
        _      <- IO.println {
          val s              = median(small)
          val l              = median(large)
          val (total, _)     = timing.minBy(_._1)
          val lat            = timing.map(_._2).sortBy(_.size).last
          def pct(p: Double) = lat((lat.size * p).toInt.min(lat.size - 1)).toMicros
          f"""
             |WS LOAD RESULT
             |  1 KiB notifications : ${50 * 2000 / s.toMillis.toDouble * 1000}%.0f msg/s (${s.toMillis} ms for 100000)
             |  1 MiB notifications : ${10 * 20 / l.toMillis.toDouble * 1000}%.1f msg/s, ${10 * 20 * 1.0 / l.toMillis * 1000}%.1f MiB/s (${l.toMillis} ms)
             |  calls               : ${50 * 500 / total.toMillis.toDouble * 1000}%.0f req/s, p50 ${pct(
              0.5
            )} µs, p99 ${pct(0.99)} µs
             |""".stripMargin
        }
      yield ()
    }
  }
