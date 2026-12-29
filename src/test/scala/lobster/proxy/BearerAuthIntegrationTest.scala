// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.proxy

import cats.effect.IO
import cats.effect.Resource
import com.comcast.ip4s.*
import io.circe.Json
import io.circe.syntax.*
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import lobster.desc.*
import org.http4s.AuthScheme
import org.http4s.Credentials
import org.http4s.HttpRoutes
import org.http4s.Method
import org.http4s.Request
import org.http4s.Uri
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.client.Client
import org.http4s.dsl.io.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.headers.Authorization
import org.typelevel.otel4s.metrics.Meter

// An HTTP backend behind a Bearer token, like a managed JSON-RPC API.
class BearerAuthIntegrationTest extends munit.CatsEffectSuite {

  private val portNumber = AtomicInteger(11_900)

  private val expectedToken = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJsb2JzdGVyIn0.c2lnbmF0dXJl"

  // Answers only a request with `Authorization: Bearer <expectedToken>`.
  private val node: HttpRoutes[IO] =
    HttpRoutes.of[IO] { case req @ POST -> Root =>
      req.headers.get[Authorization] match
        case Some(Authorization(Credentials.Token(AuthScheme.Bearer, `expectedToken`))) =>
          req.as[Json].flatMap { body =>
            Ok(
              Json.obj(
                "jsonrpc" -> "2.0".asJson,
                "id"      -> body.hcursor.downField("id").focus.asJson,
                "result"  -> "0xbearer".asJson
              )
            )
          }
        case _ => Forbidden()
    }

  private def stack(endpoint: Int => RemoteDesc.HttpEndpoint): Resource[IO, (Client[IO], Int)] =
    val nodePort    = portNumber.getAndIncrement()
    val lobsterPort = Port.fromInt(portNumber.getAndIncrement()).get
    val topology    = TopologyDesc(
      backends = Map("node" -> endpoint(nodePort)),
      frontends = Map("main" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("node")))
    )
    for
      _       <- lobster.Fixtures.serve(node, nodePort)
      remotes <- MultiInterpreter(Meter.noop[IO], CacheDesc(maxBytes = 1024L)).runA(topology)
      _       <- LobsterServer.multiEntrypoint(host"0.0.0.0", lobsterPort, remotes, ParserMode.Strict, Meter.noop[IO])
      client  <- EmberClientBuilder.default[IO].build
    yield (client, lobsterPort.value)

  private def call(client: Client[IO], port: Int): IO[Json] =
    client.expect[Json](
      Request[IO](Method.POST, Uri.unsafeFromString(s"http://localhost:$port/"))
        .withEntity(Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 1.asJson, "method" -> "eth_chainId".asJson))
    )

  test("an HttpEndpoint with authScheme Bearer sends its authToken as a Bearer token") {
    val endpoint = (port: Int) =>
      RemoteDesc.HttpEndpoint(
        "node",
        s"http://localhost:$port",
        authToken = expectedToken,
        authScheme = AuthSchemeDesc.Bearer
      )
    stack(endpoint).use { (client, port) =>
      call(client, port).map(json => assertEquals(json.hcursor.get[String]("result"), Right("0xbearer"), json))
    }
  }

  test("an HttpEndpoint with the default Basic scheme does not send a Bearer token") {
    val endpoint = (port: Int) => RemoteDesc.HttpEndpoint("node", s"http://localhost:$port", authToken = expectedToken)
    stack(endpoint).use { (client, port) =>
      call(client, port).map(json =>
        assert(json.hcursor.downField("error").succeeded, s"expected an error, got: $json")
      )
    }
  }
}
