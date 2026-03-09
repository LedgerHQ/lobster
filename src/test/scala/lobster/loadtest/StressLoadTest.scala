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
import org.http4s.ember.client.EmberClientBuilder
import org.testcontainers.DockerClientFactory
import org.testcontainers.Testcontainers
import org.testcontainers.containers.BindMode
import scala.concurrent.duration.*

class StressLoadTest extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 5.minutes

  private lazy val runTimestamp =
    LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd_HH-mm-ss"))

  private def topology(port1: Int, port2: Int): TopologyDesc.Simple =
    val backend1 = RemoteDesc.Endpoint("backend1", s"http://localhost:$port1")
    val backend2 = RemoteDesc.Endpoint("backend2", s"http://localhost:$port2")

    val primary = RemoteDesc.Endpoint(
      "primary",
      s"http://localhost:$port1",
      healthDesc = HealthCheckDesc.Periodic(
        HealthCheckActionDesc.CheckJrpc(WireRequest(RequestID.Num(1), "eth_chainId", None)),
        period = 2.seconds
      )
    )
    val secondary = RemoteDesc.Endpoint(
      "secondary",
      s"http://localhost:$port2",
      healthDesc = HealthCheckDesc.AlwaysEnabled
    )

    val lbPool = RemoteDesc.LoadBalancer(
      List(
        WeightedRemote(RemoteDesc.Ref("backend1"), 1),
        WeightedRemote(RemoteDesc.Ref("backend2"), 1)
      )
    )
    val secondaryPool = RemoteDesc.LoadBalancer(
      List(
        WeightedRemote(RemoteDesc.Ref("backend2"), 1)
      )
    )

    val refs: Map[String, RemoteDesc] = Map(
      "backend1"       -> backend1,
      "backend2"       -> backend2,
      "primary"        -> primary,
      "secondary"      -> secondary,
      "lb_pool"        -> lbPool,
      "secondary_pool" -> secondaryPool,
      "rpc_failover"   -> RemoteDesc.Failover(
        primary = RemoteDesc.Ref("lb_pool"),
        fallback = RemoteDesc.Ref("secondary_pool")
      ),
      "fallback_pair" -> RemoteDesc.FallBack(
        primary = RemoteDesc.Ref("primary"),
        fallback = RemoteDesc.Ref("secondary")
      ),
      "rewrite_backend" -> RemoteDesc.Rewrite(
        remote = RemoteDesc.Ref("backend2"),
        mapping = Map("custom_method" -> "eth_blockNumber")
      )
    )

    val root = RemoteDesc.Switch(
      remotes = List(
        SwitchBranch("eth_getLogs", RemoteDesc.Ref("rpc_failover")),
        SwitchBranch("custom_method", RemoteDesc.Ref("rewrite_backend"))
      ),
      default = RemoteDesc.Ref("rpc_failover")
    )

    TopologyDesc.Simple(refs, root)

  private def setup: Resource[IO, (MockJsonRpcBackend, Int)] =
    for
      backend1 <- MockJsonRpcBackend.start("backend-1", 19001)
      backend2 <- MockJsonRpcBackend.start("backend-2", 19002)

      lobsterPort = 19082
      adminPort   = 19182

      desc = LobsterDesc(
        remote = topology(backend1.port, backend2.port),
        port = Port.fromInt(lobsterPort).get,
        adminPort = Port.fromInt(adminPort).get,
        telemetry = Telemetry.Enabled.No,
        log = scribe.Level.Warn
      )

      _ <- Lobster.of(desc).background
      _ <- Resource.eval(waitForLobster(adminPort))
    yield (backend1, lobsterPort)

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
          classpathResourceMapping = Seq(FileSystemBind("k6/stress.js", "/home/k6/test.js", BindMode.READ_ONLY))
        )
        container.start()
        container
      }
    )(k6 => IO.blocking(k6.stop()))

  private def runK6(lobsterPort: Int, scenario: String): IO[Unit] =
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
        _ <- fs2.Stream.emit(logs).through(fs2.text.utf8.encode).through(Files[IO].writeAll(filePath)).compile.drain
        _ <- IO.blocking(assert(statusCode == 0, s"K6 exited with code $statusCode\n$logs"))
      yield ()
    }

  test("stress: all backends healthy".tag(munit.Tag("loadtest"))) {
    setup.use: (_, lobsterPort) =>
      runK6(lobsterPort, "backend-healthy")
  }

  test("stress: one backend unhealthy".tag(munit.Tag("loadtest"))) {
    setup.use: (backend1, lobsterPort) =>
      backend1.setHealthy(false) *> runK6(lobsterPort, "backend-unhealthy")
  }

  test("stress: one backend with rpc-error".tag(munit.Tag("loadtest"))) {
    setup.use: (backend1, lobsterPort) =>
      backend1.setRpcError(true) *> runK6(lobsterPort, "backend-rpc-error")
  }
