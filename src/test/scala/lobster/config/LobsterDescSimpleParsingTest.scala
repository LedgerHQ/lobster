// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import com.comcast.ip4s.*
import lobster.*
import lobster.ParserMode.Lenient
import lobster.desc.*
import org.http4s.Uri

class LobsterDescParsingTest extends munit.FunSuite:

  test("Parsing LobsterDesc: minimal configuration") {
    val toml =
      """
        |[remote]
        |refs = {}
        |root = { type = "Endpoint", name = "simple", uri = "http://localhost:8545" }
      """.stripMargin

    val expected = LobsterDesc(
      remote = TopologyDesc.Simple(
        refs = Map.empty,
        root = RemoteDesc.Endpoint(
          name = "simple",
          uri = "http://localhost:8545",
          path = "",
          authToken = "",
          healthDesc = HealthCheckDesc.AlwaysEnabled,
          version = Version.V2,
          ignoreInvalidCert = false
        )
      ),
      host = host"0.0.0.0",
      port = port"8082",
      adminHost = host"0.0.0.0",
      adminPort = port"18082",
      log = scribe.Level.Info,
      telemetry = Telemetry.Enabled.Yes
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
      remote = TopologyDesc.Simple(
        refs = Map.empty,
        root = RemoteDesc.Endpoint(
          name = "full",
          uri = "http://localhost:8545",
          path = "/api",
          authToken = "token123",
          healthDesc = HealthCheckDesc.AlwaysEnabled,
          version = Version.V1,
          ignoreInvalidCert = false
        )
      ),
      host = Host.fromString("127.0.0.1").get,
      port = port"9090",
      adminHost = Host.fromString("127.0.0.1").get,
      adminPort = port"19090",
      log = scribe.Level.Debug,
      telemetry = Telemetry.Enabled.No,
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
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val node2 = RemoteDesc.Endpoint(
      name = "node2",
      uri = "http://node2:8545",
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val archive = RemoteDesc.Endpoint(
      name = "archive",
      uri = "http://archive:8545",
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val loadBalanced = RemoteDesc.LoadBalancer(
      List(WeightedRemote(RemoteDesc.Ref("node1"), 2), WeightedRemote(RemoteDesc.Ref("node2"), 1))
    )

    val expected = LobsterDesc(
      remote = TopologyDesc.Simple(
        refs = Map(
          "node1"        -> node1,
          "node2"        -> node2,
          "archive"      -> archive,
          "loadBalanced" -> loadBalanced
        ),
        root = RemoteDesc.Switch(
          List(SwitchBranch(RpcMethod("eth_getLogs"), RemoteDesc.Ref("archive"))),
          RemoteDesc.Ref("loadBalanced")
        )
      ),
      host = Host.fromString("0.0.0.0").get,
      port = port"8080",
      adminHost = host"0.0.0.0",
      adminPort = port"18082",
      log = scribe.Level.Warn,
      telemetry = Telemetry.Enabled.Yes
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
        case Right(desc) => assertEquals(desc.log, expectedLevel)
        case Left(err)   => fail(s"Failed to parse TOML with log level $levelStr: $err")
      }
    }
  }

  test("Parsing LobsterDesc: telemetry options") {
    val testCases = List(
      ("Yes", Telemetry.Enabled.Yes),
      ("No", Telemetry.Enabled.No),
      ("LoadTest", Telemetry.Enabled.LoadTest)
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
        case Right(desc) => assertEquals(desc.telemetry, expectedTelemetry)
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
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val secondaryEndpoint = RemoteDesc.Endpoint(
      name = "secondary",
      uri = "http://secondary:8545",
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysDisabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val expected = LobsterDesc(
      remote = TopologyDesc.Simple(
        refs = Map(
          "primary"   -> primaryEndpoint,
          "secondary" -> secondaryEndpoint
        ),
        root = RemoteDesc.FallBack(RemoteDesc.Ref("primary"), RemoteDesc.Ref("secondary"))
      ),
      host = Host.fromString("192.168.1.100").get,
      port = Port.fromString("3000").get,
      adminHost = Host.fromString("192.168.1.101").get,
      adminPort = Port.fromString("13000").get,
      log = scribe.Level.Error,
      telemetry = Telemetry.Enabled.No
    )

    val obtained = parse(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing TopologyDesc.Multi: multi-topology configuration") {
    val toml =
      """
        |[remote.backends]
        |api = { type = "Endpoint", name = "api", uri = "http://api-server:8545" }
        |archive = { type = "Endpoint", name = "archive", uri = "http://archive-server:8545" }
        |
        |[remote.frontends]
        |"/api/v1" = { path = "/api/v1", remote = { type = "Ref", name = "api" } }
        |"/archive" = { path = "/archive", remote = { type = "Ref", name = "archive" } }
      """.stripMargin

    val apiEndpoint = RemoteDesc.Endpoint(
      name = "api",
      uri = "http://api-server:8545",
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val archiveEndpoint = RemoteDesc.Endpoint(
      name = "archive",
      uri = "http://archive-server:8545",
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = Version.V2,
      ignoreInvalidCert = false
    )

    val expected = LobsterDesc(
      remote = TopologyDesc.Multi(
        backends = Map(
          "api"     -> apiEndpoint,
          "archive" -> archiveEndpoint
        ),
        frontends = Map(
          "/api/v1"  -> FrontendDesc(Uri.Path.unsafeFromString("/api/v1"), RemoteDesc.Ref("api")),
          "/archive" -> FrontendDesc(Uri.Path.unsafeFromString("/archive"), RemoteDesc.Ref("archive"))
        )
      ),
      host = host"0.0.0.0",
      port = port"8082",
      adminHost = host"0.0.0.0",
      adminPort = port"18082",
      log = scribe.Level.Info,
      telemetry = Telemetry.Enabled.Yes
    )

    val obtained = parse(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Parsing LobsterDesc: top-level configuration with all options") {
    val toml =
      """
        |host = "10.0.0.1"
        |port = 5000
        |adminHost = "10.0.0.2"
        |adminPort = 15000
        |log = "TRACE"
        |telemetry = "Yes"
        |parsing = "Strict"
        |
        |[remote]
        |refs = {}
        |root = { type = "Endpoint", name = "toplevel", uri = "http://toplevel:8545" }
      """.stripMargin

    val expected = LobsterDesc(
      remote = TopologyDesc.Simple(
        refs = Map.empty,
        root = RemoteDesc.Endpoint(
          name = "toplevel",
          uri = "http://toplevel:8545",
          path = "",
          authToken = "",
          healthDesc = HealthCheckDesc.AlwaysEnabled,
          version = Version.V2,
          ignoreInvalidCert = false
        )
      ),
      host = Host.fromString("10.0.0.1").get,
      port = Port.fromString("5000").get,
      adminHost = Host.fromString("10.0.0.2").get,
      adminPort = Port.fromString("15000").get,
      log = scribe.Level.Trace,
      telemetry = Telemetry.Enabled.Yes,
      parsing = ParserMode.Strict
    )

    val obtained = parse(toml)

    assertEquals(obtained, Right(expected))
  }
