// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import com.comcast.ip4s.*
import lobster.*
import lobster.config.parse
import lobster.desc.*
import org.http4s.Uri

class LobsterDescMultiParsingTest extends munit.FunSuite:

  test("TOML requires names on backend and inline remote definitions") {
    val unnamed = List(
      """{ type = "Deny" }""",
      """{ type = "LoadBalancer", strategy = { type = "PeakEwma" }, remotes = ["node"] }""",
      """{ type = "Switch", name = "router", remotes = [], default = { type = "Deny" } }"""
    )
    unnamed.foreach { remote =>
      val toml =
        s"""[remote.backends]
           |node = { type = "HttpEndpoint", name = "node", uri = "http://node:8545" }
           |backend = $remote
           |[remote.frontends]
           |"/" = { httpPath = "/", remote = "backend" }
           |""".stripMargin
      assert(parse(toml).left.exists(_.toString.contains("name")), remote)
    }
  }

  test("Parsing TopologyDesc: minimal configuration") {
    val toml =
      """
        |[remote.backends]
        |api = { type = "HttpEndpoint", name = "api", uri = "http://api-server:8545" }
        |
        |[remote.frontends]
        |"/api" = { httpPath = "/api", remote = { type = "Ref", name = "api" } }
      """.stripMargin

    val apiEndpoint = RemoteDesc.HttpEndpoint(
      name = "api",
      uri = "http://api-server:8545"
    )

    val expected = LobsterDesc(
      remote = TopologyDesc(
        backends = Map("api" -> apiEndpoint),
        frontends = Map("/api" -> FrontendDesc(Uri.Path.unsafeFromString("/api"), RemoteDesc.Ref("api")))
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

  test("Parsing TopologyDesc: multiple backends with different endpoints") {
    val toml =
      """
        |[remote.backends]
        |mainnet = { type = "HttpEndpoint", name = "mainnet", uri = "https://mainnet.infura.io:8545", authToken = "Bearer token123" }
        |testnet = { type = "HttpEndpoint", name = "testnet", uri = "https://testnet.infura.io:8545", path = "/v1" }
        |archive = { type = "HttpEndpoint", name = "archive", uri = "http://archive.local:8545", version = "V1", ignoreInvalidCert = true }
        |
        |[remote.frontends]
        |"/mainnet" = { httpPath = "/mainnet", remote = "mainnet" }
        |"/testnet" = { httpPath = "/testnet", remote = "testnet" }
        |"/archive" = { httpPath = "/archive", remote = "archive" }
      """.stripMargin

    val mainnetEndpoint = RemoteDesc.HttpEndpoint(
      name = "mainnet",
      uri = "https://mainnet.infura.io:8545",
      authToken = "Bearer token123"
    )

    val testnetEndpoint = RemoteDesc.HttpEndpoint(
      name = "testnet",
      uri = "https://testnet.infura.io:8545",
      path = "/v1"
    )

    val archiveEndpoint = RemoteDesc.HttpEndpoint(
      name = "archive",
      uri = "http://archive.local:8545",
      version = Version.V1,
      ignoreInvalidCert = true
    )

    val expected = LobsterDesc(
      remote = TopologyDesc(
        backends = Map(
          "mainnet" -> mainnetEndpoint,
          "testnet" -> testnetEndpoint,
          "archive" -> archiveEndpoint
        ),
        frontends = Map(
          "/mainnet" -> FrontendDesc(Uri.Path.unsafeFromString("/mainnet"), RemoteDesc.Ref("mainnet")),
          "/testnet" -> FrontendDesc(Uri.Path.unsafeFromString("/testnet"), RemoteDesc.Ref("testnet")),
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

  test("Parsing TopologyDesc: with load balancer backend") {
    val toml =
      """
        |[remote.backends]
        |node1 = { type = "HttpEndpoint", name = "node1", uri = "http://node1:8545" }
        |node2 = { type = "HttpEndpoint", name = "node2", uri = "http://node2:8545" }
        |loadBalanced = {
        |  type = "LoadBalancer",
        |  name = "pool",
        |  strategy = { type = "WeightedRoundRobin" },
        |  remotes = [
        |    { remote = { type = "Ref", name = "node1" }, weight = 3 },
        |    { remote = { type = "Ref", name = "node2" }, weight = 1 }
        |  ]
        |}
        |
        |[remote.frontends]
        |"/rpc" = { httpPath = "/rpc", remote = { type = "Ref", name = "loadBalanced" } }
      """.stripMargin

    val node1 = RemoteDesc.HttpEndpoint(
      name = "node1",
      uri = "http://node1:8545"
    )

    val node2 = RemoteDesc.HttpEndpoint(
      name = "node2",
      uri = "http://node2:8545"
    )

    val loadBalanced = RemoteDesc.LoadBalancer(
      "pool",
      List(WeightedRemote(RemoteDesc.Ref("node1"), 3), WeightedRemote(RemoteDesc.Ref("node2"), 1))
    )

    val expected = LobsterDesc(
      remote = TopologyDesc(
        backends = Map(
          "node1"        -> node1,
          "node2"        -> node2,
          "loadBalanced" -> loadBalanced
        ),
        frontends = Map(
          "/rpc" -> FrontendDesc(Uri.Path.unsafeFromString("/rpc"), RemoteDesc.Ref("loadBalanced"))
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

  test("Parsing TopologyDesc: with fallback backend") {
    val toml =
      """
        |[remote.backends]
        |primary = { type = "HttpEndpoint", name = "primary", uri = "http://primary:8545" }
        |backup = { type = "HttpEndpoint", name = "backup", uri = "http://backup:8545" }
        |resilient = {
        |  type = "FallBack",
        |  name = "resilient",
        |  primary = { type = "Ref", name = "primary" },
        |  fallback = { type = "Ref", name = "backup" }
        |}
        |
        |[remote.frontends]
        |"/eth" = { httpPath = "/eth", remote = { type = "Ref", name = "resilient" } }
      """.stripMargin

    val primary = RemoteDesc.HttpEndpoint(
      name = "primary",
      uri = "http://primary:8545"
    )

    val backup = RemoteDesc.HttpEndpoint(
      name = "backup",
      uri = "http://backup:8545"
    )

    val resilient = RemoteDesc.FallBack("resilient", RemoteDesc.Ref("primary"), RemoteDesc.Ref("backup"))

    val expected = LobsterDesc(
      remote = TopologyDesc(
        backends = Map(
          "primary"   -> primary,
          "backup"    -> backup,
          "resilient" -> resilient
        ),
        frontends = Map(
          "/eth" -> FrontendDesc(Uri.Path.unsafeFromString("/eth"), RemoteDesc.Ref("resilient"))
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

  test("Parsing TopologyDesc: with switch backend") {
    val toml =
      """
        |[remote.backends]
        |fast = { type = "HttpEndpoint", name = "fast", uri = "http://fast-node:8545" }
        |archive = { type = "HttpEndpoint", name = "archive", uri = "http://archive-node:8545" }
        |smart = {
        |  type = "Switch",
        |  name = "smart",
        |  remotes = [
        |    { name = "eth_getLogs", remote = { type = "Ref", name = "archive" } },
        |    { name = "eth_getBlockByNumber", remote = { type = "Ref", name = "archive" } }
        |  ],
        |  default = { type = "Ref", name = "fast" }
        |}
        |
        |[remote.frontends]
        |"/smart" = { httpPath = "/smart", remote = { type = "Ref", name = "smart" } }
      """.stripMargin

    val fast = RemoteDesc.HttpEndpoint(
      name = "fast",
      uri = "http://fast-node:8545"
    )

    val archive = RemoteDesc.HttpEndpoint(
      name = "archive",
      uri = "http://archive-node:8545"
    )

    val smart = RemoteDesc.Switch(
      "smart",
      List(
        SwitchBranch(RpcMethod("eth_getLogs"), RemoteDesc.Ref("archive")),
        SwitchBranch(RpcMethod("eth_getBlockByNumber"), RemoteDesc.Ref("archive"))
      ),
      RemoteDesc.Ref("fast")
    )

    val expected = LobsterDesc(
      remote = TopologyDesc(
        backends = Map(
          "fast"    -> fast,
          "archive" -> archive,
          "smart"   -> smart
        ),
        frontends = Map(
          "/smart" -> FrontendDesc(Uri.Path.unsafeFromString("/smart"), RemoteDesc.Ref("smart"))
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

  test("Parsing TopologyDesc: complex multi-level routing") {
    val toml =
      """
        |host = "192.168.1.100"
        |port = 3000
        |adminPort = 13000
        |log = "DEBUG"
        |telemetry = "No"
        |
        |[remote.backends]
        |mainnet_fast = { type = "HttpEndpoint", name = "mainnet_fast", uri = "http://mainnet-fast:8545" }
        |mainnet_archive = { type = "HttpEndpoint", name = "mainnet_archive", uri = "http://mainnet-archive:8545" }
        |testnet_node = { type = "HttpEndpoint", name = "testnet_node", uri = "http://testnet:8545" }
        |
        |mainnet_balanced = {
        |  type = "LoadBalancer",
        |  name = "mainnet_balanced",
        |  strategy = { type = "WeightedRoundRobin" },
        |  remotes = [
        |    { remote = { type = "Ref", name = "mainnet_fast" }, weight = 2 },
        |    { remote = { type = "Ref", name = "mainnet_archive" }, weight = 1 }
        |  ]
        |}
        |
        |mainnet_switch = {
        |  type = "Switch",
        |  name = "mainnet_switch",
        |  remotes = [
        |    { name = "eth_getLogs", remote = { type = "Ref", name = "mainnet_archive" } },
        |    { name = "debug_traceTransaction", remote = { type = "Ref", name = "mainnet_archive" } }
        |  ],
        |  default = { type = "Ref", name = "mainnet_balanced" }
        |}
        |
        |[remote.frontends]
        |"/mainnet" = { httpPath = "/mainnet", remote = { type = "Ref", name = "mainnet_switch" } }
        |"/testnet" = { httpPath = "/testnet", remote = { type = "Ref", name = "testnet_node" } }
        |"/health" = { httpPath = "/health", remote = { type = "Ref", name = "mainnet_fast" } }
      """.stripMargin

    val mainnetFast = RemoteDesc.HttpEndpoint(
      name = "mainnet_fast",
      uri = "http://mainnet-fast:8545"
    )

    val mainnetArchive = RemoteDesc.HttpEndpoint(
      name = "mainnet_archive",
      uri = "http://mainnet-archive:8545"
    )

    val testnetNode = RemoteDesc.HttpEndpoint(
      name = "testnet_node",
      uri = "http://testnet:8545"
    )

    val mainnetBalanced = RemoteDesc.LoadBalancer(
      "mainnet_balanced",
      List(
        WeightedRemote(RemoteDesc.Ref("mainnet_fast"), 2),
        WeightedRemote(RemoteDesc.Ref("mainnet_archive"), 1)
      )
    )

    val mainnetSwitch = RemoteDesc.Switch(
      "mainnet_switch",
      List(
        SwitchBranch(RpcMethod("eth_getLogs"), RemoteDesc.Ref("mainnet_archive")),
        SwitchBranch(RpcMethod("debug_traceTransaction"), RemoteDesc.Ref("mainnet_archive"))
      ),
      RemoteDesc.Ref("mainnet_balanced")
    )

    val expected = LobsterDesc(
      remote = TopologyDesc(
        backends = Map(
          "mainnet_fast"     -> mainnetFast,
          "mainnet_archive"  -> mainnetArchive,
          "testnet_node"     -> testnetNode,
          "mainnet_balanced" -> mainnetBalanced,
          "mainnet_switch"   -> mainnetSwitch
        ),
        frontends = Map(
          "/mainnet" -> FrontendDesc(Uri.Path.unsafeFromString("/mainnet"), RemoteDesc.Ref("mainnet_switch")),
          "/testnet" -> FrontendDesc(Uri.Path.unsafeFromString("/testnet"), RemoteDesc.Ref("testnet_node")),
          "/health"  -> FrontendDesc(Uri.Path.unsafeFromString("/health"), RemoteDesc.Ref("mainnet_fast"))
        )
      ),
      host = Host.fromString("192.168.1.100").get,
      port = Port.fromString("3000").get,
      adminHost = host"0.0.0.0",
      adminPort = Port.fromString("13000").get,
      log = scribe.Level.Debug,
      telemetry = Telemetry.Enabled.No
    )

    val obtained = parse(toml)

    assertEquals(obtained, Right(expected))
  }

  test("Mirror defaults and positive limits") {
    import scala.concurrent.duration.*
    def read(options: String) = parse(s"""[remote.backends]
      |main = { type = "Deny", name = "main" }
      |candidate = { type = "Deny", name = "candidate" }
      |test = { type = "Mirror", name = "test", primary = "main", shadow = "candidate"$options }
      |[remote.frontends]
      |"/" = { httpPath = "/", remote = "test" }
      |""".stripMargin).map(_.remote.backends("test"))

    val expected = RemoteDesc.Mirror("test", RemoteDesc.Ref("main"), RemoteDesc.Ref("candidate"), 64, 30.seconds)
    assertEquals(read(""), Right(expected))
    assertEquals(
      read(""", maxConcurrent = 2, timeout = "500ms""""),
      Right(expected.copy(maxConcurrent = 2, timeout = 500.millis))
    )
    assert(read(", maxConcurrent = 0").isLeft)
    assert(read(""", timeout = "0s"""").isLeft)
  }

  test("Parsing TopologyDesc: with failover backend") {
    val toml =
      """
        |[remote.backends]
        |primary = { type = "HttpEndpoint", name = "primary", uri = "http://primary:8545" }
        |secondary = { type = "HttpEndpoint", name = "secondary", uri = "http://secondary:8545" }
        |resilient = {
        |  type = "JrpcFailover",
        |  name = "resilient",
        |  primary = { type = "Ref", name = "primary" },
        |  fallback = { type = "Ref", name = "secondary" }
        |}
        |
        |[remote.frontends]
        |"/api" = { httpPath = "/api", remote = { type = "Ref", name = "resilient" } }
      """.stripMargin

    val primary = RemoteDesc.HttpEndpoint(
      name = "primary",
      uri = "http://primary:8545"
    )

    val secondary = RemoteDesc.HttpEndpoint(
      name = "secondary",
      uri = "http://secondary:8545"
    )

    val resilient = RemoteDesc.Failover("resilient", RemoteDesc.Ref("primary"), RemoteDesc.Ref("secondary"))

    val expected = LobsterDesc(
      remote = TopologyDesc(
        backends = Map(
          "primary"   -> primary,
          "secondary" -> secondary,
          "resilient" -> resilient
        ),
        frontends = Map(
          "/api" -> FrontendDesc(Uri.Path.unsafeFromString("/api"), RemoteDesc.Ref("resilient"))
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

  test("Parsing TopologyDesc: with rewrite backend") {
    val toml =
      """
        |[remote.backends]
        |base = { type = "HttpEndpoint", name = "base", uri = "http://base:8545" }
        |modified = {
        |  type = "Rewrite",
        |  name = "modified",
        |  remote = { type = "Ref", name = "base" },
        |  mapping = { "eth_getBalance" = "custom_getBalance", "eth_blockNumber" = "custom_blockNumber" }
        |}
        |
        |[remote.frontends]
        |"/rewrite" = { httpPath = "/rewrite", remote = { type = "Ref", name = "modified" } }
      """.stripMargin

    val base = RemoteDesc.HttpEndpoint(
      name = "base",
      uri = "http://base:8545"
    )

    val modified = RemoteDesc.Rewrite(
      "modified",
      RemoteDesc.Ref("base"),
      Map(
        RpcMethod("eth_getBalance")  -> RpcMethod("custom_getBalance"),
        RpcMethod("eth_blockNumber") -> RpcMethod("custom_blockNumber")
      )
    )

    val expected = LobsterDesc(
      remote = TopologyDesc(
        backends = Map(
          "base"     -> base,
          "modified" -> modified
        ),
        frontends = Map(
          "/rewrite" -> FrontendDesc(Uri.Path.unsafeFromString("/rewrite"), RemoteDesc.Ref("modified"))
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

  test("Parsing TopologyDesc: with instrumented backend") {
    val toml =
      """
        |[remote.backends]
        |raw = { type = "HttpEndpoint", name = "raw", uri = "http://raw:8545" }
        |monitored = {
        |  type = "Instrumented",
        |  remote = { type = "Ref", name = "raw" },
        |  name = "production-metrics"
        |}
        |
        |[remote.frontends]
        |"/monitored" = { httpPath = "/monitored", remote = { type = "Ref", name = "monitored" } }
      """.stripMargin

    val raw = RemoteDesc.HttpEndpoint(
      name = "raw",
      uri = "http://raw:8545"
    )

    val monitored = RemoteDesc.Instrumented(RemoteDesc.Ref("raw"), "production-metrics")

    val expected = LobsterDesc(
      remote = TopologyDesc(
        backends = Map(
          "raw"       -> raw,
          "monitored" -> monitored
        ),
        frontends = Map(
          "/monitored" -> FrontendDesc(Uri.Path.unsafeFromString("/monitored"), RemoteDesc.Ref("monitored"))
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

  test("Parsing TopologyDesc: frontend with direct endpoint reference") {
    val toml =
      """
        |[remote.backends]
        |api = { type = "HttpEndpoint", name = "api", uri = "http://api:8545" }
        |
        |[remote.frontends]
        |"/direct" = { 
        |  httpPath = "/direct", 
        |  remote = { type = "HttpEndpoint", name = "direct", uri = "http://direct:8545", authToken = "Bearer secret" }
        |}
        |"/ref" = { httpPath = "/ref", remote = { type = "Ref", name = "api" } }
      """.stripMargin

    val api = RemoteDesc.HttpEndpoint(
      name = "api",
      uri = "http://api:8545"
    )

    val directEndpoint = RemoteDesc.HttpEndpoint(
      name = "direct",
      uri = "http://direct:8545",
      authToken = "Bearer secret"
    )

    val expected = LobsterDesc(
      remote = TopologyDesc(
        backends = Map("api" -> api),
        frontends = Map(
          "/direct" -> FrontendDesc(Uri.Path.unsafeFromString("/direct"), directEndpoint),
          "/ref"    -> FrontendDesc(Uri.Path.unsafeFromString("/ref"), RemoteDesc.Ref("api"))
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

  test("Parsing TopologyDesc: empty backends and frontends") {
    val toml =
      """
        |[remote.backends]
        |[remote.frontends]
      """.stripMargin

    val expected = LobsterDesc(
      remote = TopologyDesc(
        backends = Map.empty,
        frontends = Map.empty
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

  test("Parsing TopologyDesc: with QueryParamSwitch backend") {
    val toml =
      """
        |[remote.backends]
        |regular = { type = "HttpEndpoint", name = "regular", uri = "http://localhost:8545" }
        |mev_blink = { type = "HttpEndpoint", name = "mev_blink", uri = "http://blink:8545" }
        |mev_merkle = { type = "HttpEndpoint", name = "mev_merkle", uri = "http://merkle:8545" }
        |
        |[remote.backends.router]
        |type = "QueryParamSwitch"
        |name = "router"
        |key = "mevProvider"
        |default = "regular"
        |remotes = [
        |  { value = "blink", remote = "mev_blink" },
        |  { value = "merkle", remote = "mev_merkle" }
        |]
        |
        |[remote.frontends]
        |"/rpc" = { httpPath = "/rpc", remote = "router" }
      """.stripMargin

    val regular   = RemoteDesc.HttpEndpoint(name = "regular", uri = "http://localhost:8545")
    val mevBlink  = RemoteDesc.HttpEndpoint(name = "mev_blink", uri = "http://blink:8545")
    val mevMerkle = RemoteDesc.HttpEndpoint(name = "mev_merkle", uri = "http://merkle:8545")
    val router    = RemoteDesc.QueryParamSwitch(
      "router",
      key = "mevProvider",
      remotes = List(
        QueryParamBranch("blink", RemoteDesc.Ref("mev_blink")),
        QueryParamBranch("merkle", RemoteDesc.Ref("mev_merkle"))
      ),
      default = RemoteDesc.Ref("regular")
    )

    val expected = LobsterDesc(
      remote = TopologyDesc(
        backends = Map(
          "regular"    -> regular,
          "mev_blink"  -> mevBlink,
          "mev_merkle" -> mevMerkle,
          "router"     -> router
        ),
        frontends = Map("/rpc" -> FrontendDesc(Uri.Path.unsafeFromString("/rpc"), RemoteDesc.Ref("router")))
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

  test("Parsing TopologyDesc: QueryParamSwitch with custom healthMode") {
    val toml =
      """
        |[remote.backends]
        |a = { type = "HttpEndpoint", name = "a", uri = "http://a:8545" }
        |b = { type = "HttpEndpoint", name = "b", uri = "http://b:8545" }
        |
        |[remote.backends.router]
        |type = "QueryParamSwitch"
        |name = "router"
        |key = "debug"
        |default = "b"
        |healthMode = "AllHealthy"
        |remotes = [
        |  { value = "1", remote = "a" }
        |]
        |
        |[remote.frontends]
        |"/rpc" = { httpPath = "/rpc", remote = "router" }
      """.stripMargin

    val obtained = parse(toml)

    obtained match {
      case Right(desc) =>
        desc.remote.backends("router") match {
          case RemoteDesc.QueryParamSwitch("router", key, remotes, _, healthMode) =>
            assertEquals(key, "debug")
            assertEquals(remotes.head.value, "1")
            assertEquals(healthMode, SwitchHealthMode.AllHealthy)
          case other => fail(s"Expected QueryParamSwitch, got: $other")
        }
      case Left(err) => fail(s"Failed to parse TOML: $err")
    }
  }

  test("Parsing TopologyDesc: with ParamSwitch backend") {
    val toml =
      """
        |[remote.backends]
        |cached = { type = "HttpEndpoint", name = "cached", uri = "http://localhost:8899" }
        |direct = { type = "HttpEndpoint", name = "direct", uri = "http://direct:8899" }
        |
        |[remote.backends.router]
        |type = "ParamSwitch"
        |name = "router"
        |path = "$[1].commitment"
        |default = "cached"
        |healthMode = "AnyHealthy"
        |remotes = [
        |  { value = "confirmed", remote = "direct" },
        |  { value = "processed", remote = "direct" }
        |]
        |
        |[remote.frontends]
        |"/" = { httpPath = "/", remote = "router" }
      """.stripMargin

    parse(toml) match {
      case Right(desc) =>
        desc.remote.backends("router") match {
          case RemoteDesc.ParamSwitch("router", path, remotes, default, healthMode) =>
            assertEquals(path, "$[1].commitment")
            assertEquals(remotes.map(_.value), List("confirmed", "processed"))
            assertEquals(default, RemoteDesc.Ref("cached"))
            assertEquals(healthMode, SwitchHealthMode.AnyHealthy)
          case other => fail(s"Expected ParamSwitch, got: $other")
        }
      case Left(err) => fail(s"Failed to parse TOML: $err")
    }
  }

  test("Parsing TopologyDesc: ParamSwitch rejects invalid JSONPath") {
    List("1.commitment", "$.*", "$.foo bar", "$..commitment").foreach { invalidPath =>
      val toml =
        s"""
          |[remote.backends]
          |a = { type = "HttpEndpoint", name = "a", uri = "http://a:8899" }
          |
          |[remote.backends.router]
          |type = "ParamSwitch"
          |name = "router"
          |path = "$invalidPath"
          |default = "a"
          |remotes = []
          |
          |[remote.frontends]
          |"/" = { httpPath = "/", remote = "router" }
        """.stripMargin

      assert(parse(toml).isLeft, s"Expected $invalidPath to be rejected")
    }
  }

  test("Parsing TopologyDesc: rejects duplicate Cache names, including inline remotes") {
    def toml(inlineName: String) =
      s"""
         |[remote.backends]
         |node = { type = "HttpEndpoint", name = "node", uri = "http://node:8545" }
         |cached = { type = "Cache", name = "cache-short", ttl = "1s", remote = "node", store = "mem" }
         |[remote.stores.mem]
         |strategy = { type = "Memory", maxBytes = 1024 }
         |
         |[remote.backends.router]
         |type = "Switch"
         |name = "router"
         |default = "cached"
         |remotes = [
         |  { name = "getBlock", remote = { type = "Cache", name = "$inlineName", ttl = "60s", remote = "node", store = "mem" } }
         |]
         |
         |[remote.frontends]
         |"/a" = { httpPath = "/a", remote = "router" }
         |"/b" = { httpPath = "/b", remote = "cached" }
      """.stripMargin

    assert(parse(toml("cache-static")).isRight)
    parse(toml("cache-short")) match
      case Left(err) => assert(err.toString.contains("cache-short"), err.toString)
      case Right(_)  => fail("Expected duplicate Cache names to be rejected")
  }

  test("Cache accepts zero or at least one millisecond of TTL") {
    def withTtl(ttl: String) = parse(s"""[remote.stores.mem]
      |strategy = { type = "Memory", maxBytes = 1024 }
      |[remote.backends]
      |node = { type = "HttpEndpoint", name = "node", uri = "http://node:8545" }
      |blocks = { type = "Cache", name = "blocks", ttl = "$ttl", remote = "node", store = "mem" }
      |[remote.frontends]
      |"/" = { httpPath = "/", remote = "blocks" }
      |""".stripMargin)
    assert(withTtl("0s").isRight)
    assert(withTtl("1ms").isRight)
    assert(withTtl("500 microseconds").left.exists(_.toString.contains("ttl")))
  }

  test("Parsing: an older configuration stops with a message that says what to write") {
    def toml(
        top: String = "",
        store: String = """, store = "mem""""
    ) =
      s"""$top
         |[remote.stores.mem]
         |strategy = { type = "Memory", maxBytes = 1024 }
         |backpressure = { maxConcurrent = 10 }
         |[remote.backends]
         |node = { type = "HttpEndpoint", name = "node", uri = "http://node:8545" }
         |blocks = { type = "Cache", name = "blocks", ttl = "1s", remote = "node"$store }
         |
         |[remote.frontends]
         |"/" = { httpPath = "/", remote = "blocks" }
      """.stripMargin
    def error(toml: String) = parse(toml).fold(_.toString, _ => fail("Expected the configuration to be rejected"))

    assert(parse(toml()).isRight)
    assert(error(toml(store = "")).contains("Cache 'blocks' needs a store"))
    assert(error(toml(top = "[cache]\nmaxBytes = 1024")).contains("Memory strategy"))
    assert(error(toml().replace("1024", "0")).contains("maxBytes >= 1"))
    assert(error(toml(store = """, store = "node"""")).contains("Undefined stores"))
    assert(error(toml().replace("maxConcurrent = 10", "maxConcurrent = 0")).contains("maxConcurrent"))
    assert(error(toml().replace("maxConcurrent = 10", "maxConcurrent = -1")).contains("maxConcurrent"))
    assert(
      parse(
        toml().replace("maxConcurrent = 10", "type = \"TokenBucket\", capacity = 10, refresh = { interval = \"1s\" }")
      ).isLeft
    )
    assert(parse(toml().replace("HttpEndpoint", "Store")).isLeft)
    assert(parse(toml().replace("Memory", "Unknown")).isLeft)
    assert(parse(toml(store = """, store = { type = "Memory", maxBytes = 1024 }""")).isLeft)
  }

  test("Parsing FrontendDesc: logRpcError defaults to None") {
    val toml =
      """
        |[remote.backends]
        |api = { type = "HttpEndpoint", name = "api", uri = "http://api:8545" }
        |
        |[remote.frontends]
        |"/api" = { httpPath = "/api", remote = "api" }
      """.stripMargin

    val obtained = parse(toml)

    obtained match
      case Right(desc) =>
        val frontend = desc.remote.frontends("/api")
        assertEquals(frontend.logRpcError, None)
      case Left(err) => fail(s"Failed to parse TOML: $err")
  }

  test("Parsing FrontendDesc: logRpcError.method with explicit pattern") {
    val toml =
      """
        |[remote.backends]
        |api = { type = "HttpEndpoint", name = "api", uri = "http://api:8545" }
        |
        |[remote.frontends]
        |"/api" = { httpPath = "/api", remote = "api", logRpcError = { method = "^eth_sendRawTransaction$|^eth_call$" } }
      """.stripMargin

    val obtained = parse(toml)

    obtained match
      case Right(desc) =>
        val frontend = desc.remote.frontends("/api")
        assertEquals(
          frontend.logRpcError,
          Some(FrontendRpcErrorLogDesc("^eth_sendRawTransaction$|^eth_call$"))
        )
      case Left(err) => fail(s"Failed to parse TOML: $err")
  }
