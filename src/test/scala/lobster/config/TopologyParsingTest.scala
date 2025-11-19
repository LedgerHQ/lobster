package lobster.config

import lobster.*
import lobster.desc.*
import scala.concurrent.duration.DurationInt

class TopologyParsingTest extends munit.FunSuite:

  import lobster.scripting.dsl.*

  test("Parsing topology: endpoint with minimal config") {
    val toml =
      """
        |[refs]
        |[root]
        |type = "Endpoint"
        |name = "minimal"
        |uri = "http://localhost:8333"
      """.stripMargin

    val expected = RemoteDesc.Endpoint(
      name = "minimal",
      uri = "http://localhost:8333",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing topology: endpoint with auth & ignoreInvalidCert config") {
    val toml =
      """
        |[refs]
        |[root]
        |type = "Endpoint"
        |name = "minimal"
        |uri = "http://localhost:8333"
        |authToken = "secret"
        |ignoreInvalidCert = true
      """.stripMargin

    val expected = RemoteDesc.Endpoint(
      name = "minimal",
      uri = "http://localhost:8333",
      path = None,
      authToken = Some("secret"),
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = true
    )

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing topology: endpoint with periodic health check") {
    val toml =
      """
        |[refs]
        |[root]
        |type = "Endpoint"
        |name = "health"
        |uri = "http://localhost:8334"
        |healthDesc = { type = "Periodic", action = { type = "CheckHttp", path = "/health" }, period = "30s" }
        |version = "V1"
      """.stripMargin

    val expected = RemoteDesc.Endpoint(
      name = "health",
      uri = "http://localhost:8334",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.Periodic(
        HealthCheckActionDesc.CheckHttp("/health"),
        scala.concurrent.duration.Duration("30s").asInstanceOf[scala.concurrent.duration.FiniteDuration]
      ),
      version = Version.V1,
      ignoreInvalidCert = false
    )

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }
  test("Parsing topology: short references") {
    val toml =
      """
        |[refs]
        |node1 = { type = "Endpoint", name = "node1", uri = "http://node1:8545" }
        |node2 = { type = "Endpoint", name = "node2", uri = "http://node2:8545" }
        |
        |[root]
        |type = "LoadBalancer"
        |remotes = [
        |  { remote = "node1", weight = 3 },
        |  { remote = "node2", weight = 1 }
        |]
      """.stripMargin

    val node1 = RemoteDesc.Endpoint(
      name = "node1",
      uri = "http://node1:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val node2 = RemoteDesc.Endpoint(
      name = "node2",
      uri = "http://node2:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val expected = RemoteDesc.LoadBalancer(List((node1, 3), (node2, 1)))

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing topology: load balancer") {
    val toml =
      """
        |[refs]
        |node1 = { type = "Endpoint", name = "node1", uri = "http://node1:8545" }
        |node2 = { type = "Endpoint", name = "node2", uri = "http://node2:8545", timeout = "5s" }
        |
        |[root]
        |type = "LoadBalancer"
        |remotes = [
        |  { remote = { type = "Ref", name = "node1" }, weight = 3 },
        |  { remote = { type = "Ref", name = "node2" }, weight = 1 }
        |]
      """.stripMargin

    val node1 = RemoteDesc.Endpoint(
      name = "node1",
      uri = "http://node1:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val node2 = RemoteDesc.Endpoint(
      name = "node2",
      uri = "http://node2:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false,
      timeout = Some(5.seconds)
    )

    val expected = RemoteDesc.LoadBalancer(List((node1, 3), (node2, 1)))

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing topology: fallback") {
    val toml =
      """
        |[refs]
        |primary = { type = "Endpoint", name = "primary", uri = "http://primary:8545" }
        |
        |[root]
        |type = "FallBack"
        |primary = { type = "Ref", name = "primary" }
        |fallback = { type = "Endpoint", name = "fallback", uri = "http://fallback:8545" }
      """.stripMargin

    val primaryEndpoint = RemoteDesc.Endpoint(
      name = "primary",
      uri = "http://primary:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val fallbackEndpoint = RemoteDesc.Endpoint(
      name = "fallback",
      uri = "http://fallback:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val expected = RemoteDesc.FallBack(primaryEndpoint, fallbackEndpoint)

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing topology: jrpc failover") {
    val toml =
      """
        |[refs]
        |[root]
        |type = "JrpcFailover"
        |primary = { type = "Endpoint", name = "primary", uri = "http://primary:8545" }
        |fallback = { type = "Endpoint", name = "fallback", uri = "http://fallback:8545" }
        |filter = { type = "IsError" }
      """.stripMargin

    val primaryEndpoint = RemoteDesc.Endpoint(
      name = "primary",
      uri = "http://primary:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val fallbackEndpoint = RemoteDesc.Endpoint(
      name = "fallback",
      uri = "http://fallback:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val expected = RemoteDesc.Failover(primaryEndpoint, fallbackEndpoint, JrpcResponseFilter.IsError)

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing topology: method switch") {
    val toml =
      """
        |[refs]
        |regular = { type = "Endpoint", name = "regular", uri = "http://regular:8545" }
        |archive = { type = "Endpoint", name = "archive", uri = "http://archive:8545" }
        |
        |[root]
        |type = "Switch"
        |remotes = [
        |  { name = "eth_getLogs", remote = { type = "Ref", name = "archive" } },
        |  { name = "debug_traceTransaction", remote = { type = "Ref", name = "archive" } }
        |]
        |default = { type = "Ref", name = "regular" }
      """.stripMargin

    val regularEndpoint = RemoteDesc.Endpoint(
      name = "regular",
      uri = "http://regular:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val archiveEndpoint = RemoteDesc.Endpoint(
      name = "archive",
      uri = "http://archive:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val expected = RemoteDesc.Switch(
      List(
        ("eth_getLogs", archiveEndpoint),
        ("debug_traceTransaction", archiveEndpoint)
      ),
      regularEndpoint
    )

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing topology: rewrite") {
    val toml =
      """
        |[refs]
        |backend = { type = "Endpoint", name = "backend", uri = "http://backend:8545" }
        |
        |[root]
        |type = "Rewrite"
        |remote = { type = "Ref", name = "backend" }
        |mapping = { "ledger_sendMevProtectedTransaction" = "eth_sendRawTransaction", "custom_method" = "eth_call" }
      """.stripMargin

    val backendEndpoint = RemoteDesc.Endpoint(
      name = "backend",
      uri = "http://backend:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val expected = RemoteDesc.Rewrite(
      backendEndpoint,
      Map(
        "ledger_sendMevProtectedTransaction" -> "eth_sendRawTransaction",
        "custom_method"                      -> "eth_call"
      )
    )

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing topology: complex nested configuration".only) {
    val toml =
      """
        |[refs]
        |node1 = { type = "Endpoint", name = "node1", uri = "http://node1:8545" }
        |node2 = { type = "Endpoint", name = "node2", uri = "http://node2:8545" }
        |archive = { type = "Endpoint", name = "archive", uri = "http://archive:8545" }
        |loadBalanced = {
        |  type = "LoadBalancer",
        |  remotes = [
        |    { remote = "node1", weight = 2 },
        |    { remote = "node2", weight = 1 }
        |  ]
        |}
        |
        |withFallback = {
        |  type = "FallBack",
        |  primary = "loadBalanced",
        |  fallback = "archive"
        |}
        |
        |[root]
        |type = "Switch"
        |remotes = [
        |  { name = "eth_getLogs", remote = "archive" }
        |]
        |default = "withFallback"
      """.stripMargin

    val node1 = RemoteDesc.Endpoint(
      name = "node1",
      uri = "http://node1:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val node2 = RemoteDesc.Endpoint(
      name = "node2",
      uri = "http://node2:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val archive = RemoteDesc.Endpoint(
      name = "archive",
      uri = "http://archive:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val loadBalanced = RemoteDesc.LoadBalancer(List((node1, 2), (node2, 1)))
    val withFallback = RemoteDesc.FallBack(loadBalanced, archive)

    val expected = RemoteDesc.Switch(
      List(("eth_getLogs", archive)),
      withFallback
    )

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing topology: reference usage") {
    val toml =
      """
        |[refs]
        |myEndpoint = { type = "Endpoint", name = "ep", uri = "http://localhost:8545" }
        |
        |[root]
        |type = "Ref"
        |name = "myEndpoint"
      """.stripMargin

    val expected = RemoteDesc.Endpoint(
      name = "ep",
      uri = "http://localhost:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing topology: health check variants") {
    val toml =
      """
        |[refs]
        |disabled = { type = "Endpoint", name = "disabled", uri = "http://disabled:8545", healthDesc = { type = "AlwaysDisabled" } }
        |jrpcCheck = { 
        |  type = "Endpoint", 
        |  name = "jrpc", 
        |  uri = "http://jrpc:8545",
        |  healthDesc = { 
        |    type = "Periodic", 
        |    action = { type = "CheckJrpc", request = { id = 1, method = "eth_blockNumber" } }, 
        |    period = "10s" 
        |  }
        |}
        |
        |[root]
        |type = "FallBack"
        |primary = { type = "Ref", name = "jrpcCheck" }
        |fallback = { type = "Ref", name = "disabled" }
      """.stripMargin

    val disabledEndpoint = RemoteDesc.Endpoint(
      name = "disabled",
      uri = "http://disabled:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysDisabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val jrpcEndpoint = RemoteDesc.Endpoint(
      name = "jrpc",
      uri = "http://jrpc:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.Periodic(
        HealthCheckActionDesc.CheckJrpc(WireRequest(RequestID.Num(1), "eth_blockNumber", None)),
        scala.concurrent.duration.Duration("10s").asInstanceOf[scala.concurrent.duration.FiniteDuration]
      ),
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val expected = RemoteDesc.FallBack(jrpcEndpoint, disabledEndpoint)

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing topology: jrpc failover with simple filter") {
    val toml =
      """
        |[refs]
        |[root]
        |type = "JrpcFailover"
        |primary = { type = "Endpoint", name = "primary", uri = "http://primary:8545" }
        |fallback = { type = "Endpoint", name = "fallback", uri = "http://fallback:8545" }
        |filter = { type = "IsError" }
      """.stripMargin

    val primaryEndpoint = RemoteDesc.Endpoint(
      name = "primary",
      uri = "http://primary:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val fallbackEndpoint = RemoteDesc.Endpoint(
      name = "fallback",
      uri = "http://fallback:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val expected = RemoteDesc.Failover(
      primaryEndpoint,
      fallbackEndpoint,
      JrpcResponseFilter.IsError
    )

    val obtained = parseTopology(toml)

    assertEquals(obtained, Right(expected))
  }
