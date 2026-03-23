// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.loadtest

import cats.effect.IO
import cats.effect.Resource
import com.comcast.ip4s.*
import fs2.io.file.Files
import fs2.io.file.Path
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import lobster.*
import lobster.remotes.Failover
import lobster.remotes.Fallback
import org.http4s.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.headers.`Content-Type`
import scala.concurrent.duration.*
import scala.sys.process.*

/**
 * Local-only load test suite.
 * Use it to validate performance and behaviour before and after refactors.
 *
 * Setup: two in-memory MockJsonRpcBackend instances wired directly into a Lobster
 * instance — no TCP loopback between Lobster and the backends. Only the k6 →
 * Lobster leg (k6 runs in Docker) uses real networking, which is the path under test.
 *
 * Topology:
 *   FallBack
 *     ├── Failover
 *     │     ├── backend1 (primary)
 *     │     └── backend2 (secondary)
 *     └── backend2 (secondary)
 *
 * Three scenarios run in sequence:
 *   - `backend-healthy`   — both backends up; all traffic resolved by backend1.
 *   - `backend-unhealthy` — backend1 marked unhealthy; FallBack transparently
 *     routes all traffic to backend2.
 *   - `backend-rpc-error` — backend1 returns RPC-level errors; Failover absorbs
 *     them and retries with backend2.
 */
class LoadTest extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 10.minutes

  private lazy val runTimestamp =
    LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd_HH-mm-ss"))

  private val healthCheckSettleTime = 3.seconds

  private val lobsterFixture = ResourceSuiteLocalFixture(
    "lobster",
    for
      backend1 <- MockJsonRpcBackend.make("backend-1")
      backend2 <- MockJsonRpcBackend.make("backend-2")

      failover      = Failover(backend1, backend2)
      fallbackChain = Fallback(failover, backend2)

      lobsterPort = 19082
      adminPort   = 19182

      _ <- Resource.eval(Lobster.initializeLogging(scribe.Level.Warn))
      _ <- LobsterServer
        .singleEntrypoint(host"0.0.0.0", Port.fromInt(lobsterPort).get, fallbackChain, ParserMode.Lenient)
      _ <- LobsterServer
        .singleAdmin(host"0.0.0.0", Port.fromInt(adminPort).get, fallbackChain)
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

  private def runK6Script(lobsterPort: Int): IO[(Int, String)] =
    IO.blocking {
      val scriptPath = getClass.getResource("/k6/load.js").getFile
      val output     = new StringBuilder
      val logger     = ProcessLogger(
        line => output.append(line).append("\n"),
        line => output.append(line).append("\n")
      )
      val exitCode = Process(
        Seq("k6", "run", "--no-usage-report", scriptPath),
        None,
        "TARGET_URL" -> s"http://localhost:$lobsterPort"
      ) ! logger
      (exitCode, output.toString)
    }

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
    val dir        = Path(s"loadtest-results/$runTimestamp")
    val filePath   = Path(s"loadtest-results/$runTimestamp/$scenario.txt")
    gcForceRun *>
      JvmProfileRecorder
        .record(jvmCsvPath, scenario)
        .use: _ =>
          for
            (exitCode, logs) <- runK6Script(lobsterPort)
            _                <- Files[IO].createDirectories(dir, None)
            _                <- fs2.Stream
              .emit(logs)
              .through(fs2.text.utf8.encode)
              .through(Files[IO].writeAll(filePath))
              .compile
              .drain
            _ <- IO(assert(exitCode == 0, s"k6 exited with code $exitCode\n$logs"))
          yield ()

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
