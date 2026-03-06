// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.loadtest

import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import lobster.*
import lobster.desc.*
import org.testcontainers.Testcontainers
import org.testcontainers.k6.K6Container
import org.testcontainers.utility.MountableFile
import scala.concurrent.duration.*

class StressLoadTest extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 5.minutes

  private val phaseDuration = 10.seconds

  private def topology(port1: Int, port2: Int, port3: Int): TopologyDesc.Simple =
    val backend1 = RemoteDesc.Endpoint("backend1", s"http://localhost:$port1")
    val backend2 = RemoteDesc.Endpoint("backend2", s"http://localhost:$port2")
    val backend3 = RemoteDesc.Endpoint("backend3", s"http://localhost:$port3")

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

    val refs: Map[String, RemoteDesc] = Map(
      "backend1"         -> backend1,
      "backend2"         -> backend2,
      "backend3"         -> backend3,
      "primary"          -> primary,
      "secondary"        -> secondary,
      "lb_pool"          -> RemoteDesc.LoadBalancer(List(
        WeightedRemote(RemoteDesc.Ref("backend1"), 1),
        WeightedRemote(RemoteDesc.Ref("backend2"), 1),
        WeightedRemote(RemoteDesc.Ref("backend3"), 1)
      )),
      "fallback_pair"    -> RemoteDesc.FallBack(
        primary = RemoteDesc.Ref("primary"),
        fallback = RemoteDesc.Ref("secondary")
      ),
      "rewrite_backend"  -> RemoteDesc.Rewrite(
        remote = RemoteDesc.Ref("backend3"),
        mapping = Map("custom_method" -> "eth_blockNumber")
      )
    )

    val root = RemoteDesc.Switch(
      remotes = List(
        SwitchBranch("eth_getLogs", RemoteDesc.Ref("fallback_pair")),
        SwitchBranch("custom_method", RemoteDesc.Ref("rewrite_backend"))
      ),
      default = RemoteDesc.Ref("lb_pool")
    )

    TopologyDesc.Simple(refs, root)

  private def setup: Resource[IO, (MockJsonRpcBackend, Int)] =
    for
      backend1 <- MockJsonRpcBackend.start("backend-1", 19_001)
      backend2 <- MockJsonRpcBackend.start("backend-2", 19_002)
      backend3 <- MockJsonRpcBackend.start("backend-3", 19_003)

      lobsterPort  = 19_082
      adminPort    = 19_182

      desc = LobsterDesc(
        remote    = topology(backend1.port, backend2.port, backend3.port),
        port      = Port.fromInt(lobsterPort).get,
        adminPort = Port.fromInt(adminPort).get,
        telemetry = Telemetry.Enabled.No
      )

      _ <- Lobster.of(desc).background
      _ <- Resource.eval(waitForLobster(adminPort))
    yield (backend1, lobsterPort)

  private def waitForLobster(adminPort: Int): IO[Unit] =
    import org.http4s.ember.client.EmberClientBuilder
    EmberClientBuilder.default[IO].build.use: client =>
      val check = client
        .get(s"http://localhost:$adminPort/admin/probes/health"): r =>
          if r.status.isSuccess then IO.unit
          else IO.raiseError(new Exception(s"not healthy: ${r.status}"))
        .handleErrorWith: _ =>
          IO.sleep(500.millis) *> IO.raiseError(new Exception("lobster not ready"))

      def retry(remaining: Int): IO[Unit] =
        check.handleErrorWith: e =>
          if remaining > 0 then IO.sleep(500.millis) *> retry(remaining - 1)
          else IO.raiseError(e)

      retry(30)

  private def runK6(lobsterPort: Int): IO[Unit] = IO.blocking {
    Testcontainers.exposeHostPorts(lobsterPort)
    val k6 = new K6Container("grafana/k6:latest")
      .withTestScript(MountableFile.forClasspathResource("k6/stress.js"))
      .withScriptVar("TARGET_URL", s"http://host.testcontainers.internal:$lobsterPort")
      .withCmdOptions("--no-usage-report")
      .asInstanceOf[K6Container]
    try
      k6.start()
      val exitCode = k6.getCurrentContainerInfo().getState().getExitCodeLong()
      assert(exitCode == 0L, s"K6 exited with code $exitCode")
    finally
      k6.stop()
  }

  private def phaseCycling(backend1: MockJsonRpcBackend): IO[Unit] =
    for
      _ <- IO.println(s"── phase 1/3: all backends healthy (${phaseDuration.toSeconds}s) ──")
      _ <- IO.sleep(phaseDuration)
      _ <- IO.println(s"── phase 2/3: backend-1 unhealthy (${phaseDuration.toSeconds}s) ──")
      _ <- backend1.setHealthy(false)
      _ <- IO.sleep(phaseDuration)
      _ <- IO.println(s"── phase 3/3: backend-1 rpc-error (${phaseDuration.toSeconds}s) ──")
      _ <- backend1.setHealthy(true)
      _ <- backend1.setRpcError(true)
      _ <- IO.sleep(phaseDuration)
      _ <- backend1.reset
    yield ()

  test("stress test with phase cycling".tag(munit.Tag("loadtest"))) {
    setup.use: (backend1, lobsterPort) =>
      (phaseCycling(backend1), runK6(lobsterPort)).parTupled.void
  }
