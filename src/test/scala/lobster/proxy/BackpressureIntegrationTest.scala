// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.proxy

import cats.effect.IO
import cats.syntax.all.*
import com.comcast.ip4s.Port
import io.circe.Json
import io.circe.syntax.*
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import lobster.circe.given
import lobster.desc.*
import org.http4s.HttpRoutes
import org.http4s.Method
import org.http4s.Request
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.Uri
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.ci.CIString
import scala.concurrent.duration.*

/**
 * End-to-end check that a backpressure rejection is delivered to the HTTP client as a real
 * `429 Too Many Requests` (status line + Retry-After header + JSON-RPC error body), not just as
 * an in-process [[RouteResult.Exhausted]].
 */
class BackpressureIntegrationTest extends munit.CatsEffectSuite {

  private val portNumber: AtomicInteger = AtomicInteger(10_500)

  // capacity 1, no refill during the test window (1h interval) => req #1 admitted, req #2 rejected.
  private def topology(nodePort: Int) =
    TopologyDesc(
      backends = Map(
        "node" -> RemoteDesc.HttpEndpoint(
          "localhost",
          s"http://localhost:$nodePort",
          healthDesc = HealthCheckDesc.AlwaysEnabled,
          version = Version.V2
        )
      ),
      frontends = Map(
        "/" -> FrontendDesc(
          Uri.Path.Root,
          RemoteDesc.Backpressure(
            RemoteDesc.Ref("node"),
            BackpressureStrategyDesc.TokenBucket(capacity = 1, refresh = RefreshConfig(interval = 1.hour))
          )
        )
      )
    )

  private def retry[A](io: IO[A], n: Int): IO[A] =
    io.handleErrorWith { e =>
      if n > 0 then retry(io, n - 1).delayBy(500.millis)
      else IO.raiseError(e)
    }

  private def setup =
    val fakeNodePort = portNumber.getAndIncrement()
    val adminPort    = Port.fromInt(portNumber.getAndIncrement()).get
    val lobsterPort  = Port.fromInt(portNumber.getAndIncrement()).get
    for
      _ <- Fixtures.serve(fakeNode, fakeNodePort)
      _ <- Lobster
        .of(
          LobsterDesc(
            remote = topology(fakeNodePort),
            port = lobsterPort,
            adminPort = adminPort,
            telemetry = Telemetry.Enabled.No
          )
        )
        .background
      cli <- EmberClientBuilder.default[IO].build
      check = cli.get(s"http://localhost:$adminPort/admin/probes/health")(r =>
        if r.status.isSuccess then IO.unit else IO.raiseError(new Exception("not healthy"))
      )
      _ <- retry(check, 10).toResource
    yield (cli, lobsterPort)

  test("the second request (over budget) is returned to the client as a real 429") {
    setup.use: (client, lobsterPort) =>
      val req = Request[IO](uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"), method = Method.POST)
        .withEntity(RequestBody.single(Fixtures.someJrpcRequest))

      for
        // #1 consumes the only token and is forwarded upstream with rate-limit headers.
        _ <- client.run(req).use { resp =>
          resp.as[Json].map { _ =>
            def header(name: String): Option[String] =
              resp.headers.headers.find(_.name == CIString(name)).map(_.value)
            assertEquals(resp.status, Status.Ok)
            assertEquals(header("X-RateLimit-Limit"), Some("1"))
            assertEquals(header("X-RateLimit-Remaining"), Some("0")) // 1 token consumed
            assert(
              header("X-RateLimit-Reset").exists(_.toLongOption.isDefined),
              s"expected a numeric X-RateLimit-Reset on 200, got ${resp.headers}"
            )
            assert(header("Retry-After").isEmpty, s"Retry-After must not appear on 200, got ${resp.headers}")
          }
        }
        // #2 is rejected by backpressure and must reach the client as 429 with rate-limit headers.
        _ <- client.run(req).use { resp =>
          resp.as[Json].map { json =>
            def header(name: String): Option[String] =
              resp.headers.headers.find(_.name == CIString(name)).map(_.value)
            assertEquals(resp.status, Status.TooManyRequests)
            assert(header("Retry-After").isDefined, s"expected a Retry-After header, got ${resp.headers}")
            assertEquals(header("X-RateLimit-Limit"), Some("1"))     // capacity
            assertEquals(header("X-RateLimit-Remaining"), Some("0")) // bucket emptied by request #1
            assert(
              header("X-RateLimit-Reset").exists(_.toLongOption.isDefined),
              s"expected a numeric X-RateLimit-Reset, got ${resp.headers}"
            )
            assertEquals(json.hcursor.downField("error").get[Int]("code"), Right(-32005))
            assertEquals(json.hcursor.get[Int]("id"), Right(1))
          }
        }
      yield ()
  }

  private def fakeNode =
    def logic(body: RequestBody): IO[Http4sResponse[IO]] =
      val id   = body.values.head.id
      val json = Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id.asJson, "result" -> "ok".asJson)
      Http4sResponse[IO](status = Status.Ok).withEntity(json).pure

    HttpRoutes.of[IO]:
      case r =>
        given ParserMode = ParserMode.Strict
        r.decode[RequestBody](logic)
}
