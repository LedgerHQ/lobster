// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.loadtest

import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.io.file.Files
import fs2.io.file.Path
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import lobster.*
import lobster.remotes.Failover
import lobster.remotes.Fallback
import lobster.remotes.HttpRemote
import org.http4s.*
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.headers.`Content-Type`
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*
import scala.sys.process.*

/**
 * Local-only load test suite.
 * Use it to validate performance and behaviour before and after refactors.
 *
 * Setup: two MockJsonRpcBackend instances running as real Ember HTTP servers.
 * Lobster connects to them via HttpRemote over TCP loopback, exercising the full
 * pipeline including the JSON scanner (ResponseStreamPipeline) on the backend leg.
 * k6 (Docker) hits Lobster's Ember frontend over a second TCP leg.
 *
 * Topology:
 *   FallBack
 *     ├── Failover
 *     │     ├── HttpRemote → backend1 :19083 (primary)
 *     │     └── HttpRemote → backend2 :19084 (secondary)
 *     └── HttpRemote → backend2 :19084 (secondary)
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

  private val backend1Port = 19083
  private val backend2Port = 19084

  private val healthCheckPeriod = 1.second

  // Simulates intra-datacenter latency. At Duration.Zero the test only measures
  // lobster overhead with an instant backend, which is too optimistic.
  private val backendLatency = 10.millis

  private def makeHttpRemote(client: Client[IO], port: Int): Resource[IO, HttpRemote] =
    val uri       = Uri.unsafeFromString(s"http://localhost:$port")
    val httpCheck = client.run(Request[IO](Method.GET, uri / "health")).use(r => IO.pure(r.status == Status.Ok))
    IO.ref(true)
      .toResource
      .flatMap: ref =>
        val tick = httpCheck.attempt.flatMap:
          case Right(v) => ref.set(v)
          case Left(_)  => ref.set(false)
        Resource.eval(tick) >>
          tick
            .andWait(healthCheckPeriod)
            .foreverM
            .background
            .as(HttpRemote(client, uri, ref.get, Version.V2, name = s"backend-$port"))

  private val lobsterFixture = ResourceSuiteLocalFixture(
    "lobster",
    for
      backend1 <- MockJsonRpcBackend.start("backend-1", backend1Port, backendLatency)
      _        <- MockJsonRpcBackend.start("backend-2", backend2Port, backendLatency)

      client  <- LobsterClient.of(Meter.noop[IO], "load-test")
      remote1 <- makeHttpRemote(client, backend1Port)
      remote2 <- makeHttpRemote(client, backend2Port)

      failover      = Failover(remote1, remote2)
      fallbackChain = Fallback(failover, remote2)

      lobsterPort = 19082
      adminPort   = 19182

      _ <- Resource.eval(Lobster.initializeLogging(scribe.Level.Warn))
      _ <- LobsterServer
        .multiEntrypoint(
          host"0.0.0.0",
          Port.fromInt(lobsterPort).get,
          Map(Uri.Path.Root -> FrontendRuntime(fallbackChain, Nil)),
          ParserMode.Lenient
        )
      _ <- LobsterServer
        .multiAdmin(
          host"0.0.0.0",
          Port.fromInt(adminPort).get,
          Map(Uri.Path.Root -> FrontendRuntime(fallbackChain, Nil))
        )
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
        val batchBody =
          """[{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1},{"jsonrpc":"2.0","method":"eth_chainId","params":[],"id":2},{"jsonrpc":"2.0","method":"eth_getLogs","params":[{"fromBlock":"0x0","toBlock":"latest"}],"id":3}]"""

        fs2.Stream
          .range(0, count)
          .covary[IO]
          .parEvalMapUnordered(50): i =>
            val body = if i % 5 == 0 then heavyBody else if i % 7 == 0 then batchBody else lightBody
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
      IO.sleep(healthCheckSettleTime) *>
      backend1.setPartialRpcError(true) *>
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

  /**
   * Exercises the partial-batch Failover path: backend1 returns RPC errors
   * only for `eth_getLogs` (health check stays green). In a batch request
   * `[eth_blockNumber, eth_chainId, eth_getLogs]`, the first two items succeed
   * from backend1 and stream through directly; the third item errors, so
   * Failover drains its tail and retries that single request on backend2. The
   * final response is assembled from two sources within the same stream.
   *
   * Also exercises the single-request heavy path: a standalone `eth_getLogs`
   * errors on backend1 and is retried on backend2 individually.
   */
  test("load: partial rpc-error (eth_getLogs only)".tag(munit.Tag("loadtest"))) {
    val (backend1, lobsterPort) = lobsterFixture()
    backend1.reset *>
      IO.sleep(healthCheckSettleTime) *>
      backend1.setPartialRpcError(true) *>
      runK6(lobsterPort, "backend-partial-rpc-error")
  }
