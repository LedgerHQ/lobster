// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.loadtest

import cats.effect.IO
import cats.effect.Resource
import com.comcast.ip4s.*
import com.dimafeng.testcontainers.GenericContainer
import com.dimafeng.testcontainers.GenericContainer.FileSystemBind
import fs2.io.file.Files
import fs2.io.file.Path
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import lobster.*
import lobster.desc.*
import org.http4s.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.headers.`Content-Type`
import org.testcontainers.DockerClientFactory
import org.testcontainers.Testcontainers
import org.testcontainers.containers.BindMode
import scala.concurrent.duration.*

/**
 * Local-only load test suite
 * Use it to validate performance and behaviour before and after refactors.
 *
 * Setup: two MockJsonRpcBackend instances wired into a Lobster instance
 * with the following topology:
 * Switch
 * ├── (ignored)
 * └── FallBack
 *       ├── Failover
 *       │     ├── primary
 *       │     └── secondary
 *       └── secondary
 *
 * After warmup, load: k6 fires 500 requests/s for 500s with small & large responses.
 * JVM metrics are sampled in parallel and all results are written to `loadtest-results/<timestamp>/`.
 *
 * Three scenarios run in sequence:
 *   - `backend-healthy`   — both backends up; all traffic resolved by primary.
 *   - `backend-unhealthy` — primary marked unhealthy; failover transparently
 *     routes all traffic to secondary.
 *   - `backend-rpc-error` — primary returns RPC-level errors; fallback chain
 *     absorbs them and serves traffic from secondary.
 */
class LoadTest extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 10.minutes

  private lazy val runTimestamp =
    LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd_HH-mm-ss"))

  private val healthCheckSettleTime = 3.seconds

  private def topology(port1: Int, port2: Int): TopologyDesc.Simple =
    val primary = RemoteDesc.Endpoint(
      "primary",
      s"http://localhost:$port1",
      healthDesc = HealthCheckDesc.Periodic(
        HealthCheckActionDesc.CheckHttp("/health"),
        period = 2.seconds
      )
    )
    val secondary = RemoteDesc.Endpoint(
      "secondary",
      s"http://localhost:$port2",
      healthDesc = HealthCheckDesc.AlwaysEnabled
    )

    val refs: Map[String, RemoteDesc] = Map(
      "primary"   -> primary,
      "secondary" -> secondary,
      "failover"  -> RemoteDesc.Failover(
        primary = RemoteDesc.Ref("primary"),
        fallback = RemoteDesc.Ref("secondary")
      ),
      "fallback_chain" -> RemoteDesc.FallBack(
        primary = RemoteDesc.Ref("failover"),
        fallback = RemoteDesc.Ref("secondary")
      )
    )

    val root = RemoteDesc.Switch(
      remotes = List(
        SwitchBranch(RpcMethod("eth_blockNumber"), RemoteDesc.Ref("fallback_chain")),
        SwitchBranch(RpcMethod("eth_getLogs"), RemoteDesc.Ref("fallback_chain"))
      ),
      default = RemoteDesc.Ref("fallback_chain")
    )

    TopologyDesc.Simple(refs, root)

  private val lobsterFixture = ResourceSuiteLocalFixture(
    "lobster",
    for
      backend1 <- MockJsonRpcBackend.start("backend-1", 19001)
      _        <- MockJsonRpcBackend.start("backend-2", 19002)

      lobsterPort = 19082
      adminPort   = 19182

      desc = LobsterDesc(
        remote = topology(backend1.port, 19002),
        port = Port.fromInt(lobsterPort).get,
        adminPort = Port.fromInt(adminPort).get,
        telemetry = Telemetry.Enabled.No,
        log = scribe.Level.Warn
      )

      _ <- Lobster.of(desc).background
      _ <- Resource.eval(waitForLobster(adminPort))
      _ <- Resource.eval(warmupAllPaths(backend1, lobsterPort))
      _ <- Resource.eval(gcForceRun)
    yield (backend1, lobsterPort)
  )

  override def munitFixtures = List(lobsterFixture)

  private def waitForLobster(port: Int): IO[Unit] =
    EmberClientBuilder
      .default[IO]
      .build
      .use: client =>
        val check = client
          .get(s"http://localhost:$port/admin/probes/health"): r =>
            if r.status.isSuccess then IO.unit
            else IO.raiseError(new Exception(s"not healthy: ${r.status}"))
          .handleErrorWith: _ =>
            IO.sleep(500.millis) *> IO.raiseError(new Exception("lobster not ready"))

        def retry(remaining: Int): IO[Unit] =
          check.handleErrorWith: e =>
            if remaining > 0 then IO.sleep(500.millis) *> retry(remaining - 1)
            else IO.raiseError(e)

        retry(30)

  private def k6(lobsterPort: Int): Resource[IO, GenericContainer] =
    Resource.make(
      IO.blocking {
        Testcontainers.exposeHostPorts(lobsterPort)
        val container = GenericContainer(
          dockerImage = "grafana/k6:latest",
          command = Seq("run", "--no-usage-report", "/home/k6/test.js"),
          env = Map("TARGET_URL" -> s"http://host.testcontainers.internal:$lobsterPort"),
          classpathResourceMapping = Seq(FileSystemBind("k6/load.js", "/home/k6/test.js", BindMode.READ_ONLY))
        )
        container.start()
        container
      }
    )(k6 => IO.blocking(k6.stop()))

  private def gcForceRun: IO[Unit] =
    IO.blocking(System.gc()) *> IO.sleep(2.seconds)

  private def sendRequests(lobsterPort: Int, count: Int): IO[Unit] =
    EmberClientBuilder
      .default[IO]
      .build
      .use: client =>
        val uri       = Uri.unsafeFromString(s"http://localhost:$lobsterPort")
        val lightBody = """{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}"""
        val heavyBody =
          """{"jsonrpc":"2.0","method":"eth_getLogs","params":[{"fromBlock":"0x0","toBlock":"latest"}],"id":1}"""

        fs2.Stream
          .range(0, count)
          .covary[IO]
          .parEvalMapUnordered(50): i =>
            val body = if i % 5 == 0 then heavyBody else lightBody
            val req  = Request[IO](Method.POST, uri)
              .withEntity(body)
              .putHeaders(`Content-Type`(MediaType.application.json))
            client.expect[String](req).void
          .compile
          .drain

  private def warmupAllPaths(backend1: MockJsonRpcBackend, lobsterPort: Int): IO[Unit] =
    sendRequests(lobsterPort, 3000) *>
      backend1.setHealthy(false) *>
      IO.sleep(healthCheckSettleTime) *>
      sendRequests(lobsterPort, 3000) *>
      backend1.reset *>
      IO.sleep(healthCheckSettleTime) *>
      backend1.setRpcError(true) *>
      sendRequests(lobsterPort, 3000) *>
      backend1.reset *>
      IO.sleep(healthCheckSettleTime)

  private def runK6(lobsterPort: Int, scenario: String): IO[Unit] =
    val jvmCsvPath = Path(s"loadtest-results/$runTimestamp/jvm-metrics.csv")
    gcForceRun *>
      JvmProfileRecorder
        .record(jvmCsvPath, scenario)
        .use: _ =>
          k6(lobsterPort).use { k6 =>
            for
              (statusCode, logs) <- IO.blocking {
                val statusCode = DockerClientFactory
                  .instance()
                  .client()
                  .waitContainerCmd(k6.containerId)
                  .start()
                  .awaitStatusCode()
                val logs = k6.container.getLogs()
                (statusCode, logs)
              }
              dir      = Path(s"loadtest-results/$runTimestamp")
              filePath = Path(s"loadtest-results/$runTimestamp/$scenario.txt")
              _ <- Files[IO].createDirectories(dir, None)
              _ <- fs2.Stream
                .emit(logs)
                .through(fs2.text.utf8.encode)
                .through(Files[IO].writeAll(filePath))
                .compile
                .drain
              _ <- IO.blocking(assert(statusCode == 0, s"K6 exited with code $statusCode\n$logs"))
            yield ()
          }

  test("load: all backends healthy".tag(munit.Tag("loadtest"))) {
    val (backend1, lobsterPort) = lobsterFixture()
    backend1.reset *> runK6(lobsterPort, "backend-healthy")
  }

  test("load: one backend unhealthy".tag(munit.Tag("loadtest"))) {
    val (backend1, lobsterPort) = lobsterFixture()
    backend1.reset *>
      backend1.setHealthy(false) *>
      IO.sleep(healthCheckSettleTime) *>
      runK6(lobsterPort, "backend-unhealthy")
  }

  test("load: one backend with rpc-error".tag(munit.Tag("loadtest"))) {
    val (backend1, lobsterPort) = lobsterFixture()
    backend1.reset *>
      IO.sleep(healthCheckSettleTime) *>
      backend1.setRpcError(true) *>
      runK6(lobsterPort, "backend-rpc-error")
  }
