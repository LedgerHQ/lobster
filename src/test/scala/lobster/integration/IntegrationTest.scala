// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.integration

import cats.effect.IO
import cats.effect.Resource
import com.comcast.ip4s.*
import io.circe.Json
import io.circe.parser.parse as parseJson
import lobster.*
import lobster.desc.*
import lobster.desc.FrontendDesc
import lobster.loadtest.MockJsonRpcBackend
import org.http4s.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.headers.`Content-Type`
import scala.concurrent.duration.*

/**
 * Simulated e2e test for Lobster's full request chain.
 *
 * Topology:
 *   Switch
 *   └── fallback_chain: FallBack
 *         ├── failover: Failover
 *         │     ├── primary
 *         │     └── secondary
 *         └── secondary
 */
class IntegrationTest extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 30.seconds

  private val healthCheckSettleTime = 3.seconds

  private val backendPort1 = 19011
  private val backendPort2 = 19012
  private val lobsterPort  = 19091
  private val adminPort    = 19191

  private def topology: TopologyDesc =
    val backends: Map[String, RemoteDesc] = Map(
      "primary" -> RemoteDesc.HttpEndpoint(
        "primary",
        s"http://localhost:$backendPort1",
        healthDesc = HealthCheckDesc.Periodic(
          HealthCheckActionDesc.CheckHttp("/health"),
          period = 2.seconds
        )
      ),
      "secondary" -> RemoteDesc.HttpEndpoint(
        "secondary",
        s"http://localhost:$backendPort2",
        healthDesc = HealthCheckDesc.AlwaysEnabled
      ),
      "failover" -> RemoteDesc.Failover(
        name = "failover",
        primary = RemoteDesc.Ref("primary"),
        fallback = RemoteDesc.Ref("secondary")
      ),
      "fallback_chain" -> RemoteDesc.FallBack(
        name = "fallback_chain",
        primary = RemoteDesc.Ref("failover"),
        fallback = RemoteDesc.Ref("secondary")
      ),
      "router" -> RemoteDesc.Switch(
        name = "router",
        remotes = List(
          SwitchBranch(RpcMethod("eth_blockNumber"), RemoteDesc.Ref("fallback_chain")),
          SwitchBranch(RpcMethod("eth_getLogs"), RemoteDesc.Ref("fallback_chain"))
        ),
        default = RemoteDesc.Ref("fallback_chain")
      )
    )

    TopologyDesc(
      backends = backends,
      frontends = Map("/" -> FrontendDesc(org.http4s.Uri.Path.Root, RemoteDesc.Ref("router")))
    )

  private val lobsterFixture = ResourceSuiteLocalFixture(
    "integration",
    for
      backend1 <- MockJsonRpcBackend.start("backend-1", backendPort1)
      _        <- MockJsonRpcBackend.start("backend-2", backendPort2)
      desc = LobsterDesc(
        remote = topology,
        port = Port.fromInt(lobsterPort).get,
        adminPort = Port.fromInt(adminPort).get,
        telemetry = Telemetry.Enabled.No,
        log = scribe.Level.Warn
      )
      _ <- Lobster.of(desc).background
      _ <- Resource.eval(waitForLobster(adminPort))
    yield backend1
  )

  override def munitFixtures = List(lobsterFixture)

  private def waitForLobster(port: Int): IO[Unit] =
    EmberClientBuilder
      .default[IO]
      .build
      .use: client =>
        def check: IO[Unit] =
          client
            .get(s"http://localhost:$port/admin/probes/health"): r =>
              if r.status.isSuccess then IO.unit
              else IO.raiseError(new Exception(s"not healthy: ${r.status}"))
            .handleErrorWith(_ => IO.sleep(500.millis) *> IO.raiseError(new Exception("lobster not ready")))

        def retry(remaining: Int): IO[Unit] =
          check.handleErrorWith: e =>
            if remaining > 0 then IO.sleep(500.millis) *> retry(remaining - 1)
            else IO.raiseError(e)

        retry(30)

  private def sendRaw(body: String): IO[String] =
    EmberClientBuilder
      .default[IO]
      .build
      .use: client =>
        val uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort")
        client.expect[String](
          Request[IO](Method.POST, uri)
            .withEntity(body)
            .putHeaders(`Content-Type`(MediaType.application.json))
        )

  private def parseResponse(raw: String): Json =
    parseJson(raw).fold(err => fail(s"Invalid JSON: $err"), identity)

  private def assertSuccess(json: Json): Unit =
    assert(
      json.hcursor.downField("error").focus.forall(_ == Json.Null),
      s"Unexpected error in response: $json"
    )
    assert(json.hcursor.downField("result").succeeded, s"Missing 'result' field in: $json")

  private def assertBatchSuccess(json: Json, expectedSize: Int): Unit =
    assert(json.isArray, s"Expected JSON array, got: $json")
    val items = json.asArray.get
    assertEquals(items.size, expectedSize)
    items.foreach(assertSuccess)

  private def assertBlockNumberResult(json: Json): Unit =
    assertEquals(json.hcursor.get[String]("result").toOption, Some("0x134e82a"))

  private def assertLogsResult(json: Json): Unit =
    val entries = json.hcursor.downField("result").as[List[Json]].fold(e => fail(e.message), identity)
    assertEquals(entries.size, 1000)

  // eth_getLogs uses id=1 to match the mock's hardcoded pre-built response id
  private val smallRequest =
    """{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}"""

  private val largeRequest =
    """{"jsonrpc":"2.0","method":"eth_getLogs","params":[{"fromBlock":"0x0","toBlock":"latest"}],"id":1}"""

  private def batchSmallRequest(n: Int): String =
    (1 to n)
      .map(i => s"""{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":$i}""")
      .mkString("[", ",", "]")

  // eth_blockNumber(id=2) placed first so its id does not collide with eth_getLogs
  // whose mock response always carries id=1
  private val batchMixedRequest =
    """[{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":2},""" +
      """{"jsonrpc":"2.0","method":"eth_getLogs","params":[{"fromBlock":"0x0","toBlock":"latest"}],"id":1}]"""

  // ── Scenario 1: both backends healthy ───────────────────────────────────

  test("integration: healthy — small payload (eth_blockNumber)") {
    val backend1 = lobsterFixture()
    backend1.reset *>
      sendRaw(smallRequest).map: raw =>
        val json = parseResponse(raw)
        assertSuccess(json)
        assertBlockNumberResult(json)
  }

  test("integration: healthy — large payload (eth_getLogs, ~1 MB)") {
    sendRaw(largeRequest).map: raw =>
      val json = parseResponse(raw)
      assertSuccess(json)
      assertLogsResult(json)
  }

  test("integration: healthy — batch small (5× eth_blockNumber)") {
    sendRaw(batchSmallRequest(5)).map: raw =>
      assertBatchSuccess(parseResponse(raw), 5)
  }

  test("integration: healthy — batch mixed (eth_blockNumber + eth_getLogs)") {
    sendRaw(batchMixedRequest).map: raw =>
      assertBatchSuccess(parseResponse(raw), 2)
  }

  // ── Scenario 2: primary unhealthy, FallBack routes to secondary ─────────

  test("integration: primary unhealthy — small payload succeeds via secondary") {
    val backend1 = lobsterFixture()
    for
      _ <- backend1.reset *> backend1.setHealthy(false) *> IO.sleep(healthCheckSettleTime)
      r <- sendRaw(smallRequest)
      _ = { val j = parseResponse(r); assertSuccess(j); assertBlockNumberResult(j) }
    yield ()
  }

  test("integration: primary unhealthy — large payload succeeds via secondary") {
    val backend1 = lobsterFixture()
    for
      _ <- backend1.reset *> backend1.setHealthy(false) *> IO.sleep(healthCheckSettleTime)
      r <- sendRaw(largeRequest)
      _ = { val j = parseResponse(r); assertSuccess(j); assertLogsResult(j) }
    yield ()
  }

  test("integration: primary unhealthy — batch small succeeds via secondary") {
    val backend1 = lobsterFixture()
    for
      _ <- backend1.reset *> backend1.setHealthy(false) *> IO.sleep(healthCheckSettleTime)
      r <- sendRaw(batchSmallRequest(5))
      _ = assertBatchSuccess(parseResponse(r), 5)
    yield ()
  }

  test("integration: primary unhealthy — batch mixed succeeds via secondary") {
    val backend1 = lobsterFixture()
    for
      _ <- backend1.reset *> backend1.setHealthy(false) *> IO.sleep(healthCheckSettleTime)
      r <- sendRaw(batchMixedRequest)
      _ = assertBatchSuccess(parseResponse(r), 2)
    yield ()
  }

  // ── Scenario 3: primary returns RPC errors, Failover retries with secondary

  test("integration: primary rpc-error — small payload recovers via Failover") {
    val backend1 = lobsterFixture()
    for
      _ <- backend1.reset *> IO.sleep(healthCheckSettleTime) *> backend1.setRpcError(true)
      r <- sendRaw(smallRequest)
      _ = { val j = parseResponse(r); assertSuccess(j); assertBlockNumberResult(j) }
    yield ()
  }

  test("integration: primary rpc-error — large payload recovers via Failover") {
    val backend1 = lobsterFixture()
    for
      _ <- backend1.reset *> IO.sleep(healthCheckSettleTime) *> backend1.setRpcError(true)
      r <- sendRaw(largeRequest)
      _ = { val j = parseResponse(r); assertSuccess(j); assertLogsResult(j) }
    yield ()
  }

  test("integration: primary rpc-error — batch small recovers via Failover") {
    val backend1 = lobsterFixture()
    for
      _ <- backend1.reset *> IO.sleep(healthCheckSettleTime) *> backend1.setRpcError(true)
      r <- sendRaw(batchSmallRequest(5))
      _ = assertBatchSuccess(parseResponse(r), 5)
    yield ()
  }

  test("integration: primary rpc-error — batch mixed recovers via Failover") {
    val backend1 = lobsterFixture()
    for
      _ <- backend1.reset *> IO.sleep(healthCheckSettleTime) *> backend1.setRpcError(true)
      r <- sendRaw(batchMixedRequest)
      _ = assertBatchSuccess(parseResponse(r), 2)
    yield ()
  }
