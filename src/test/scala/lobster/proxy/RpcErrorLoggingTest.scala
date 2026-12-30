// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.proxy

import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import com.comcast.ip4s.Port
import io.circe.Json
import io.circe.syntax.*
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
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
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

/**
 * Verifies that the log.method pattern emits structured WARN log records for
 * matched JSON-RPC methods when the backend returns an error response.
 */
class RpcErrorLoggingTest extends munit.CatsEffectSuite {

  private val portNumber: AtomicInteger = AtomicInteger(13_100)

  private val errorCode    = -32000
  private val errorMessage = "execution reverted"

  /**
   * Backend that always returns a JSON-RPC error response.
   */
  private def errorBackend: HttpRoutes[IO] = {
    def respond(reqs: RequestBody): IO[Http4sResponse[IO]] = {
      val responses = reqs.toList.map { req =>
        val idJson = req.id match
          case RequestID.Num(v) => v.asJson
          case RequestID.Txt(v) => v.asJson
        Json.obj(
          "jsonrpc" -> "2.0".asJson,
          "id"      -> idJson,
          "error"   -> Json.obj(
            "code"    -> errorCode.asJson,
            "message" -> errorMessage.asJson
          )
        )
      }
      val body =
        if responses.size == 1 then responses.head
        else responses.asJson
      Http4sResponse[IO](status = Status.Ok).withEntity(body).pure
    }

    HttpRoutes.of[IO] { case r =>
      given ParserMode = ParserMode.Strict
      r.decode[RequestBody](respond)
    }
  }

  private def setup(
      logPattern: Option[String],
      remote: RemoteDesc = RemoteDesc.Ref("node"),
      logLevel: scribe.Level = scribe.Level.Debug
  ) = {
    val fakeNodePort = portNumber.getAndIncrement()
    val adminPort    = Port.fromInt(portNumber.getAndIncrement()).get
    val lobsterPort  = Port.fromInt(portNumber.getAndIncrement()).get

    val desc = LobsterDesc(
      remote = TopologyDesc(
        backends = Map(
          "node" -> RemoteDesc.HttpEndpoint(
            "node",
            s"http://localhost:$fakeNodePort",
            healthDesc = HealthCheckDesc.AlwaysEnabled,
            version = Version.V2
          )
        ),
        frontends = Map(
          "/" -> FrontendDesc(
            Some(Uri.Path.Root),
            remote,
            logRpcError = logPattern.map(FrontendRpcErrorLogDesc.apply)
          )
        )
      ),
      port = lobsterPort,
      adminPort = adminPort,
      telemetry = Telemetry.Enabled.No,
      log = logLevel
    )

    // Accumulates the structured JSON of every WARN record emitted.
    val warnJsons = new AtomicReference(Vector.empty[Json])

    for {
      _ <- Fixtures.serve(errorBackend, fakeNodePort)
      // The root logger is process-global and suites share one JVM, so restore
      // it on release instead of leaving this suite's level and capture handler
      // installed for everything that runs afterwards.
      _ <- Resource.make(IO.delay(scribe.Logger.root))(root => IO.delay(root.replace()).void)
      _ <- Resource.eval(Lobster.initializeLogging(desc.log))
      _ <- Resource.eval(
        IO.delay {
          val handler = scribe.handler.FunctionalLogHandler(
            record => {
              if record.level == scribe.Level.Warn then
                val json = JsonLogTransformer.logRecord2Json(record)
                warnJsons.updateAndGet(_ :+ json)
              ()
            },
            Nil
          )
          scribe.Logger.root.withHandler(handler).replace()
        }
      )
      remotes <- MultiInterpreter(Meter.noop[IO], CacheDesc(maxBytes = 1024L)).runA(desc.remote)
      _       <- (
        LobsterServer
          .multiEntrypoint(desc.host, desc.port, remotes, desc.parsing, Meter.noop[IO])
          .onFinalize(IO.unit),
        LobsterServer
          .multiAdmin(desc.adminHost, desc.adminPort, remotes)
          .onFinalize(IO.unit)
      ).parTupled
      cli <- EmberClientBuilder.default[IO].build
      check = cli.get(s"http://localhost:$adminPort/admin/probes/health")(r =>
        if r.status.isSuccess then IO.unit else IO.raiseError(new Exception("not healthy"))
      )
      _ <- retry(check, 10).toResource
    } yield (cli, lobsterPort, warnJsons)
  }

  def retry[A](io: IO[A], n: Int): IO[A] =
    io.handleErrorWith { e =>
      if n > 0 then IO.sleep(300.millis) *> retry(io, n - 1)
      else IO.raiseError(e)
    }

  private def post(client: org.http4s.client.Client[IO], lobsterPort: Port, body: Json): IO[Json] = {
    val req = Request[IO](
      uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"),
      method = Method.POST
    ).withEntity(body)
    client.run(req).use(_.as[Json])
  }

  test("matched method emits a WARN with error.kind and error.message") {
    setup(logPattern = Some("^eth_sendRawTransaction$|^eth_call$")).use { case (client, lobsterPort, warnJsons) =>
      for {
        _ <- warnJsons.set(Vector.empty).pure[IO]
        request = Json.obj(
          "jsonrpc" -> "2.0".asJson,
          "id"      -> 1.asJson,
          "method"  -> "eth_sendRawTransaction".asJson,
          "params"  -> Json.arr()
        )
        _ <- post(client, lobsterPort, request)
        _ <- IO.sleep(100.millis)
        allWarns   = warnJsons.get()
        errorWarns = allWarns.filter(j => j.hcursor.get[String]("message").exists(_.contains("RPC error from node")))
        _ <- IO(assertEquals(errorWarns.length, 1, s"expected exactly 1 RPC error WARN, got: $errorWarns"))
        errorWarn = errorWarns.head
        _ <- IO(assertEquals(errorWarn.hcursor.get[String]("rpc.method").toOption, Some("eth_sendRawTransaction")))
        _ <- IO(assertEquals(errorWarn.hcursor.get[Int]("rpc.errorCode").toOption, Some(errorCode)))
        _ <- IO(assertEquals(errorWarn.hcursor.get[String]("rpc.errorMessage").toOption, Some(errorMessage)))
        incomingWarns = allWarns.filter(j =>
          j.hcursor.get[String]("message").exists(m => m.contains("-->") && m.contains("eth_sendRawTransaction"))
        )
        _ <- IO(assertEquals(incomingWarns.length, 1, s"expected exactly 1 incoming request WARN, got: $incomingWarns"))
      } yield ()
    }
  }

  test("a method refused by a filter does NOT emit a WARN, even when logRpcError matches it") {
    val filter =
      RemoteDesc.MethodFilter("filter", RemoteDesc.Ref("node"), MethodFilterMode.Deny, List("eth_sendRawTransaction"))
    setup(logPattern = Some(".*"), remote = filter).use { case (client, lobsterPort, warnJsons) =>
      for {
        _ <- warnJsons.set(Vector.empty).pure[IO]
        request = Json.obj(
          "jsonrpc" -> "2.0".asJson,
          "id"      -> 1.asJson,
          "method"  -> "eth_sendRawTransaction".asJson,
          "params"  -> Json.arr()
        )
        answer <- post(client, lobsterPort, request)
        _      <- IO.sleep(100.millis)
        warns = warnJsons.get().filter(_.hcursor.get[String]("message").exists(_.contains("eth_sendRawTransaction")))
        _ <- IO(assertEquals(answer.hcursor.downField("error").get[Int]("code"), Right(JrpcErrors.MethodNotFound)))
        _ <- IO(assert(warns.isEmpty, s"expected no WARN for a refused method, got: $warns"))
      } yield ()
    }
  }

  test("unmatched method does NOT emit a WARN") {
    setup(logPattern = Some("^eth_sendRawTransaction$")).use { case (client, lobsterPort, warnJsons) =>
      for {
        _ <- warnJsons.set(Vector.empty).pure[IO]
        request = Json.obj(
          "jsonrpc" -> "2.0".asJson,
          "id"      -> 1.asJson,
          "method"  -> "eth_blockNumber".asJson,
          "params"  -> Json.arr()
        )
        _ <- post(client, lobsterPort, request)
        _ <- IO.sleep(100.millis)
        warns = warnJsons.get().filter(j => j.hcursor.get[String]("message").exists(_.contains("RPC error from node")))
        _ <- IO(assert(warns.isEmpty, s"expected no RPC error WARN for unmatched method, got: $warns"))
      } yield ()
    }
  }

  test("batch: only matched method triggers WARN") {
    setup(logPattern = Some("^eth_sendRawTransaction$")).use { case (client, lobsterPort, warnJsons) =>
      for {
        _ <- warnJsons.set(Vector.empty).pure[IO]
        batchRequest = Json.arr(
          Json.obj(
            "jsonrpc" -> "2.0".asJson,
            "id"      -> 1.asJson,
            "method"  -> "eth_sendRawTransaction".asJson,
            "params"  -> Json.arr()
          ),
          Json.obj(
            "jsonrpc" -> "2.0".asJson,
            "id"      -> 2.asJson,
            "method"  -> "eth_blockNumber".asJson,
            "params"  -> Json.arr()
          )
        )
        _ <- post(client, lobsterPort, batchRequest)
        _ <- IO.sleep(100.millis)
        warns = warnJsons.get().filter(j => j.hcursor.get[String]("message").exists(_.contains("RPC error from node")))
        _ <- IO(assertEquals(warns.length, 1, s"expected exactly 1 WARN for matched method in batch, got: $warns"))
        warn = warns.head
        _ <- IO(assertEquals(warn.hcursor.get[String]("rpc.method").toOption, Some("eth_sendRawTransaction")))
        _ <- IO(assertEquals(warn.hcursor.get[String]("rpc.errorMessage").toOption, Some(errorMessage)))
      } yield ()
    }
  }

  test("no log.method configured: no WARN ever emitted") {
    setup(logPattern = None).use { case (client, lobsterPort, warnJsons) =>
      for {
        _ <- warnJsons.set(Vector.empty).pure[IO]
        request = Json.obj(
          "jsonrpc" -> "2.0".asJson,
          "id"      -> 1.asJson,
          "method"  -> "eth_sendRawTransaction".asJson,
          "params"  -> Json.arr()
        )
        _ <- post(client, lobsterPort, request)
        _ <- IO.sleep(100.millis)
        warns = warnJsons.get().filter(j => j.hcursor.get[String]("message").exists(_.contains("RPC error from node")))
        _ <- IO(assert(warns.isEmpty, s"expected no WARN with empty pattern list, got: $warns"))
      } yield ()
    }
  }

  test("matched method still emits WARN when DEBUG logging is disabled (fast-path chunk scan)") {
    setup(logPattern = Some("^eth_sendRawTransaction$"), logLevel = scribe.Level.Info).use {
      case (client, lobsterPort, warnJsons) =>
        for {
          _ <- IO(
            assert(!scribe.Logger.root.includes(scribe.Level.Debug), "expected DEBUG to be disabled at Info level")
          )
          _ <- warnJsons.set(Vector.empty).pure[IO]
          request = Json.obj(
            "jsonrpc" -> "2.0".asJson,
            "id"      -> 1.asJson,
            "method"  -> "eth_sendRawTransaction".asJson,
            "params"  -> Json.arr()
          )
          _ <- post(client, lobsterPort, request)
          _ <- IO.sleep(100.millis)
          errorWarns = warnJsons
            .get()
            .filter(j => j.hcursor.get[String]("message").exists(_.contains("RPC error from node")))
          _ <- IO(assertEquals(errorWarns.length, 1, s"expected 1 RPC error WARN at Info level, got: $errorWarns"))
        } yield ()
    }
  }
}
