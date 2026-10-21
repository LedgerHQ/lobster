// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.proxy

import cats.effect.IO
import cats.effect.Resource
import com.comcast.ip4s.*
import fs2.Stream
import io.circe.Json
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import lobster.desc.*
import org.http4s.HttpRoutes
import org.http4s.Method
import org.http4s.Request
import org.http4s.Response
import org.http4s.Status
import org.http4s.Uri
import org.http4s.client.Client
import org.http4s.dsl.io.*
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

// A node that stops in the middle of a response (a reboot, a load balancer that drains it).
class CutResponseTest extends munit.CatsEffectSuite {

  private val portNumber = AtomicInteger(11_700)

  // The node sends `body`, then breaks the connection.
  private def node(body: String): HttpRoutes[IO] =
    HttpRoutes.of[IO] { case POST -> Root =>
      IO.pure(
        Response[IO](Status.Ok).withBodyStream(
          Stream.emits(body.getBytes("UTF-8")) ++ Stream.raiseError[IO](Exception("node reboot"))
        )
      )
    }

  private def stack(body: String): Resource[IO, (Client[IO], Int)] =
    val nodePort    = portNumber.getAndIncrement()
    val lobsterPort = Port.fromInt(portNumber.getAndIncrement()).get
    val topology    = TopologyDesc(
      backends = Map("node" -> RemoteDesc.HttpEndpoint("node", s"http://localhost:$nodePort")),
      frontends = Map("main" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("node")))
    )
    for
      _       <- Fixtures.serve(node(body), nodePort)
      remotes <- MultiInterpreter(Meter.noop[IO], CacheDesc(maxBytes = 1024L)).runA(topology)
      _       <- LobsterServer.multiEntrypoint(host"0.0.0.0", lobsterPort, remotes, ParserMode.Strict, Meter.noop[IO])
      client  <- EmberClientBuilder.default[IO].build
    yield (client, lobsterPort.value)

  private def post(client: Client[IO], port: Int, body: String): IO[Either[Throwable, String]] =
    client
      .run(
        Request[IO](Method.POST, Uri.unsafeFromString(s"http://localhost:$port/"))
          .withEntity(body)
          .withHeaders(org.http4s.headers.`Content-Type`(org.http4s.MediaType.application.json))
      )
      .use(_.bodyText.compile.string)
      .timeout(20.seconds)
      .attempt

  private val single = """{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":[]}"""
  private val batch  =
    """[{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_getLogs","params":[]}]"""

  test("a response cut inside an object gives the client a network error, not invalid JSON") {
    stack("""{"jsonrpc":"2.0","id":1,"result":{"number":"0x1","transactions":[""").use { (client, port) =>
      post(client, port, single).map(result => assert(result.isLeft, s"expected a cut response, got: $result"))
    }
  }

  test("a batch cut inside an object gives the client a network error, not invalid JSON") {
    stack("""[{"jsonrpc":"2.0","id":1,"result":"0x1"},{"jsonrpc":"2.0","id":2,"result":[{"address":"0x""").use {
      (client, port) =>
        post(client, port, batch).map(result => assert(result.isLeft, s"expected a cut response, got: $result"))
    }
  }

  test("a batch cut between two objects keeps the answered ids and fails only the others, as valid JSON") {
    stack("""[{"jsonrpc":"2.0","id":1,"result":"0x1"},""").use { (client, port) =>
      post(client, port, batch).map { result =>
        val items = result.toOption.flatMap(io.circe.parser.parse(_).flatMap(_.as[List[Json]]).toOption)
        assert(items.isDefined, s"expected valid JSON, got: $result")
        val byId = items.get.flatMap(j => j.hcursor.get[Int]("id").toOption.map(_ -> j)).toMap
        assertEquals(byId.keySet, Set(1, 2), result)
        assertEquals(byId(1).hcursor.get[String]("result"), Right("0x1"))
        assertEquals(byId(2).hcursor.downField("error").get[Int]("code"), Right(JrpcErrors.InternalError))
      }
    }
  }
}
