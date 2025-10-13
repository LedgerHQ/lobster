package lobster.config

import com.comcast.ip4s.*
import lobster.*
import lobster.ParserMode.Lenient
import lobster.desc.*

class LobsterDescParsingTest extends munit.FunSuite:

  test("Parsing LobsterDesc: minimal configuration") {
    val toml =
      """
        |[remote]
        |refs = {}
        |root = { type = "Endpoint", name = "simple", uri = "http://localhost:8545" }
      """.stripMargin

    val expected = LobsterDesc(
      remoteDesc = RemoteDesc.Endpoint(
        name = "simple",
        uri = "http://localhost:8545",
        path = None,
        authToken = None,
        healthDesc = HealthCheckDesc.AlwaysEnabled,
        version = Version.V2,
        ignoreInvalidCert = false
      ),
      host = host"0.0.0.0",
      port = port"8082",
      adminHost = host"0.0.0.0",
      adminPort = port"18082",
      minimumLogLevel = scribe.Level.Info,
      telemetryEnabled = Telemetry.Enabled.Yes
    )

    val obtained = parse(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing LobsterDesc: full configuration") {
    val toml =
      """
        |host = "127.0.0.1"
        |port = 9090
        |adminHost = "127.0.0.1"
        |adminPort = 19090
        |log = "DEBUG"
        |telemetry = "No"
        |parsing = "Lenient"
        |
        |[remote]
        |refs = {}
        |root = { 
        |  type = "Endpoint", 
        |  name = "full", 
        |  uri = "http://localhost:8545",
        |  path = "/api",
        |  authToken = "token123",
        |  version = "V1"
        |}
      """.stripMargin

    val expected = LobsterDesc(
      remoteDesc = RemoteDesc.Endpoint(
        name = "full",
        uri = "http://localhost:8545",
        path = Some("/api"),
        authToken = Some("token123"),
        healthDesc = HealthCheckDesc.AlwaysEnabled,
        version = Version.V1,
        ignoreInvalidCert = false
      ),
      host = Host.fromString("127.0.0.1").get,
      port = port"9090",
      adminHost = Host.fromString("127.0.0.1").get,
      adminPort = port"19090",
      minimumLogLevel = scribe.Level.Debug,
      telemetryEnabled = Telemetry.Enabled.No,
      parsing = Lenient
    )

    val obtained = parse(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing LobsterDesc: complex remote topology") {
    val toml =
      """
        |host = "0.0.0.0"
        |port = 8080
        |log = "WARN"
        |
        |[remote]
        |[remote.refs]
        |node1 = { type = "Endpoint", name = "node1", uri = "http://node1:8545" }
        |node2 = { type = "Endpoint", name = "node2", uri = "http://node2:8545" }
        |archive = { type = "Endpoint", name = "archive", uri = "http://archive:8545" }
        |
        |loadBalanced = {
        |  type = "LoadBalancer",
        |  remotes = [
        |    { remote = { type = "Ref", name = "node1" }, weight = 2 },
        |    { remote = { type = "Ref", name = "node2" }, weight = 1 }
        |  ]
        |}
        |
        |[remote.root]
        |type = "Switch"
        |remotes = [
        |  { name = "eth_getLogs", remote = { type = "Ref", name = "archive" } }
        |]
        |default = { type = "Ref", name = "loadBalanced" }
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

    val expected = LobsterDesc(
      remoteDesc = RemoteDesc.Switch(
        List(("eth_getLogs", archive)),
        loadBalanced
      ),
      host = Host.fromString("0.0.0.0").get,
      port = port"8080",
      adminHost = host"0.0.0.0",
      adminPort = port"18082",
      minimumLogLevel = scribe.Level.Warn,
      telemetryEnabled = Telemetry.Enabled.Yes
    )

    val obtained = parse(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing LobsterDesc: different log levels") {
    val testCases = List(
      ("TRACE", scribe.Level.Trace),
      ("DEBUG", scribe.Level.Debug),
      ("INFO", scribe.Level.Info),
      ("WARN", scribe.Level.Warn),
      ("ERROR", scribe.Level.Error)
    )

    testCases.foreach { (levelStr, expectedLevel) =>
      val toml =
        s"""
           |log = "$levelStr"
           |[remote]
           |refs = {}
           |root = { type = "Endpoint", name = "test", uri = "http://localhost:8545" }
         """.stripMargin

      val obtained = parse(toml)

      obtained match {
        case Right(desc) => assertEquals(desc.minimumLogLevel, expectedLevel)
        case Left(err)   => fail(s"Failed to parse TOML with log level $levelStr: $err")
      }
    }
  }

  test("Parsing LobsterDesc: telemetry options") {
    val testCases = List(
      ("Yes", Telemetry.Enabled.Yes),
      ("No", Telemetry.Enabled.No)
    )

    testCases.foreach { (telemetryStr, expectedTelemetry) =>
      val toml =
        s"""
           |telemetry = "$telemetryStr"
           |[remote]
           |refs = {}
           |root = { type = "Endpoint", name = "test", uri = "http://localhost:8545" }
         """.stripMargin

      val obtained = parse(toml)

      obtained match {
        case Right(desc) => assertEquals(desc.telemetryEnabled, expectedTelemetry)
        case Left(err)   => fail(s"Failed to parse TOML with telemetry $telemetryStr: $err")
      }
    }
  }

  test("Parsing LobsterDesc: invalid port") {
    val toml =
      """
        |port = 70000
        |[remote]
        |refs = {}
        |root = { type = "Endpoint", name = "test", uri = "http://localhost:8545" }
      """.stripMargin

    val obtained = parse(toml)

    obtained match {
      case Left(ConfigError.TomlParseError(_)) => () // Expected
      case _                                   => fail("Expected TOML parse error for invalid port")
    }
  }

  test("Parsing LobsterDesc: invalid log level") {
    val toml =
      """
        |log = "INVALID"
        |[remote]
        |refs = {}
        |root = { type = "Endpoint", name = "test", uri = "http://localhost:8545" }
      """.stripMargin

    val obtained = parse(toml)

    obtained match {
      case Left(ConfigError.TomlParseError(_)) => () // Expected
      case _                                   => fail("Expected TOML parse error for invalid log level")
    }
  }

  test("Parsing LobsterDesc: undefined reference in remote topology") {
    val toml =
      """
        |[remote]
        |refs = {}
        |root = { type = "Ref", name = "nonexistent" }
      """.stripMargin

    val obtained = parse(toml)

    obtained match {
      case Left(ConfigError.CompileError(TopologyCompiler.CompileError.UndefinedReference("nonexistent"))) =>
        () // Expected
      case _ => fail("Expected compile error for undefined reference")
    }
  }

  test("Parsing LobsterDesc: all configuration options with fallback") {
    val toml =
      """
        |host = "192.168.1.100"
        |port = 3000
        |adminHost = "192.168.1.101"
        |adminPort = 13000
        |log = "ERROR"
        |telemetry = "No"
        |
        |[remote]
        |[remote.refs]
        |primary = { type = "Endpoint", name = "primary", uri = "http://primary:8545", healthDesc = { type = "AlwaysEnabled" } }
        |secondary = { type = "Endpoint", name = "secondary", uri = "http://secondary:8545", healthDesc = { type = "AlwaysDisabled" } }
        |
        |[remote.root]
        |type = "FallBack"
        |primary = { type = "Ref", name = "primary" }
        |fallback = { type = "Ref", name = "secondary" }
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

    val secondaryEndpoint = RemoteDesc.Endpoint(
      name = "secondary",
      uri = "http://secondary:8545",
      path = None,
      authToken = None,
      healthDesc = HealthCheckDesc.AlwaysDisabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val expected = LobsterDesc(
      remoteDesc = RemoteDesc.FallBack(primaryEndpoint, secondaryEndpoint),
      host = Host.fromString("192.168.1.100").get,
      port = Port.fromString("3000").get,
      adminHost = Host.fromString("192.168.1.101").get,
      adminPort = Port.fromString("13000").get,
      minimumLogLevel = scribe.Level.Error,
      telemetryEnabled = Telemetry.Enabled.No
    )

    val obtained = parse(toml)

    assertEquals(obtained, Right(expected))
  }
