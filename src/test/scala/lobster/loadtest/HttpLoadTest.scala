// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.loadtest

import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.io.net.SocketOption
import lobster.*
import lobster.desc.*
import org.http4s.*
import org.http4s.client.Client
import org.http4s.dsl.io.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.headers.`Content-Type`
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

/**
 * Local-only HTTP load test, in process (no k6). Use it to compare the HTTP path before and after a change.
 *
 * Each scenario runs once to warm up, then 3 times; the median is printed.
 */
class HttpLoadTest extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 10.minutes

  private val nodePort    = 19283
  private val lobsterPort = port"19284"

  private val small = """{"jsonrpc":"2.0","id":1,"result":"0x1"}"""
  private val large = s"""{"jsonrpc":"2.0","id":1,"result":"0x${"ab" * (512 * 1024)}"}"""
  private val batch = (1 to 10).map(i => s"""{"jsonrpc":"2.0","id":$i,"result":"0x1"}""").mkString("[", ",", "]")

  private def node: HttpRoutes[IO] =
    HttpRoutes.of[IO] { case req @ POST -> Root =>
      req.bodyText.compile.string.map { body =>
        val answer = if body.startsWith("[") then batch else if body.contains("eth_getLogs") then large else small
        Response[IO](Status.Ok).withEntity(answer).withContentType(`Content-Type`(MediaType.application.json))
      }
    }

  private val stack: Resource[IO, Client[IO]] =
    val topology = TopologyDesc(
      backends = Map("node" -> RemoteDesc.HttpEndpoint("node", s"http://localhost:$nodePort")),
      frontends = Map("main" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("node")))
    )
    for
      _ <- EmberServerBuilder
        .default[IO]
        .withPort(Port.fromInt(nodePort).get)
        .withAdditionalSocketOptions(List(SocketOption.noDelay(true)))
        .withHttpApp(node.orNotFound)
        .build
      remotes <- MultiInterpreter(Meter.noop[IO], CacheDesc(maxBytes = 1024L)).runA(topology)
      _       <- LobsterServer.multiEntrypoint(host"0.0.0.0", lobsterPort, remotes, ParserMode.Strict, Meter.noop[IO])
      client  <- EmberClientBuilder
        .default[IO]
        .withMaxTotal(400)
        .withMaxPerKey(_ => 400)
        .withAdditionalSocketOptions(List(SocketOption.noDelay(true)))
        .build
    yield client

  private def call(client: Client[IO], body: String): IO[Unit] =
    client
      .expect[String](
        Request[IO](Method.POST, Uri.unsafeFromString(s"http://localhost:${lobsterPort.value}/"))
          .withEntity(body)
          .withContentType(`Content-Type`(MediaType.application.json))
      )
      .void

  private def rpc(id: Int, method: String) = s"""{"jsonrpc":"2.0","id":$id,"method":"$method","params":[]}"""

  // Total time, and the sorted latencies, of `calls` sequential calls for each of `clients` clients.
  private def run(
      client: Client[IO],
      clients: Int,
      calls: Int,
      body: String
  ): IO[(FiniteDuration, Vector[FiniteDuration])] =
    (1 to clients).toList
      .parTraverse(_ => (1 to calls).toList.traverse(_ => call(client, body).timed.map(_._1)))
      .timed
      .map((total, latencies) => (total, latencies.flatten.toVector.sorted))

  private def measure[A](scenario: IO[A]): IO[List[A]] = scenario *> (1 to 3).toList.traverse(_ => scenario)

  test("http: calls, large responses, batches".tag(munit.Tag("loadtest"))) {
    stack.use { client =>
      val batchBody = (1 to 10).map(rpc(_, "eth_blockNumber")).mkString("[", ",", "]")
      for
        calls   <- measure(run(client, clients = 50, calls = 1000, rpc(1, "eth_blockNumber")))
        large   <- measure(run(client, clients = 10, calls = 50, rpc(1, "eth_getLogs")))
        batches <- measure(run(client, clients = 20, calls = 200, batchBody))
        _       <- IO.println {
          def median(runs: List[(FiniteDuration, Vector[FiniteDuration])]) = runs.sortBy(_._1).apply(runs.size / 2)
          def pct(l: Vector[FiniteDuration], p: Double) = l((l.size * p).toInt.min(l.size - 1)).toMicros
          val (c, cl)                                   = median(calls)
          val (l, _)                                    = median(large)
          val (b, bl)                                   = median(batches)
          f"""
             |HTTP LOAD RESULT
             |  calls          : ${50 * 1000 / c.toMillis.toDouble * 1000}%.0f req/s, p50 ${pct(cl, 0.5)} µs, p99 ${pct(
              cl,
              0.99
            )} µs
             |  1 MiB responses: ${10 * 50 / l.toMillis.toDouble * 1000}%.1f MiB/s (${l.toMillis} ms)
             |  batches of 10  : ${20 * 200 / b.toMillis.toDouble * 1000}%.0f batch/s, p50 ${pct(
              bl,
              0.5
            )} µs, p99 ${pct(bl, 0.99)} µs
             |""".stripMargin
        }
      yield ()
    }
  }
