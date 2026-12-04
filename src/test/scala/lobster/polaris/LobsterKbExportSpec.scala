// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.polaris

import cats.effect.IO
import fs2.Stream
import io.circe.Json
import io.circe.parser.parse as parseJson
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import lobster.*
import lobster.cache.ResponseCache
import lobster.config.parse as parseToml
import lobster.desc.*
import lobster.mermaid.Flowchart
import lobster.remotes.*
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.implicits.*
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.sys.process.*

// @what: Extracts L1 KB facts from compiled Lobster Scala types, codecs, OTel registrations, and live Remote checks,
//        regenerates polaris/kb/remotes/remotes.gen.cue and polaris/kb/server/server.gen.cue, and asserts the checked-in files match.
// @ref: @/polaris/kb/remotes/remotes.gen.cue
// @ref: @/polaris/kb/remotes/remotes.rules.cue
// @ref: @/polaris/kb/server/server.gen.cue
// @ref: @/polaris/kb/server/server.rules.cue
final class LobsterKbExportSpec extends CatsEffectSuite:

  private val repoRoot: Path =
    LazyList
      .iterate(Paths.get("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .find(path => Files.exists(path.resolve("build.sbt")))
      .getOrElse(throw new IllegalStateException("could not locate repo root (no build.sbt found upward)"))

  private val remotesPkgDir     = "polaris/kb/remotes"
  private val serverPkgDir      = "polaris/kb/server"
  private val remotesExportPath = s"$remotesPkgDir/remotes.gen.cue"
  private val serverExportPath  = s"$serverPkgDir/server.gen.cue"
  private val regenCommand      = "mise run docs:gen"

  private case class FieldFact(name: String, scalaType: String, required: Boolean)

  private case class RemoteFact(
      tomlType: String,
      slug: String,
      scalaClass: String,
      category: String,
      healthSemantics: String,
      supportsWs: Boolean,
      supportsBatch: Boolean,
      fields: List[FieldFact],
      source: String,
      testSource: String,
      exampleConfigs: List[String]
  )

  private case class ErrorCodeFact(name: String, code: Int, origin: String, source: String)
  private case class MetricFact(name: String, kind: String, unit: String, description: String, source: String)
  private case class AdminEndpointFact(method: String, path: String, scope: String, description: String, source: String)
  private case class ExampleConfigFact(name: String, cuePath: String, summary: String)
  private case class UseCaseFact(
      name: String,
      title: String,
      summary: String,
      cuePath: String,
      toml: String,
      mermaid: String
  )

  private def stubRemote(healthy: Boolean): Remote = new Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] = Stream.empty
    override def healthCheck: Check                                = if healthy then Check.always else Check.never

  private def simplifyType(raw: String): String =
    val cleaned = raw
      .replace("scala.collection.immutable.", "")
      .replace("scala.concurrent.duration.", "")
      .replace("scala.", "")
      .replace("java.lang.", "")
      .replace("lobster.desc.", "")
      .replace("lobster.", "")
      .replace("<Integer>", "<Int>")
    cleaned match
      case "int"     => "Int"
      case "long"    => "Long"
      case "boolean" => "Boolean"
      case other     => other

  private def extractFields(cls: Class[?]): List[FieldFact] =
    if cls == RemoteDesc.Deny.getClass then Nil
    else
      val ctor = cls.getConstructors.headOption
        .getOrElse(throw new IllegalStateException(s"No public constructor on ${cls.getName}"))
      val companionDefaultIndexes: Set[Int] =
        val companionName = cls.getName + "$"
        scala.util
          .Try(Class.forName(companionName))
          .map(
            _.getMethods
              .map(_.getName)
              .collect { case name if name.startsWith("apply$default$") => name.stripPrefix("apply$default$").toInt }
              .toSet
          )
          .getOrElse(Set.empty)

      val ctorDefaultIndexes: Set[Int] =
        cls.getMethods
          .map(_.getName)
          .collect {
            case name if name.startsWith("$lessinit$greater$default$") =>
              name.stripPrefix("$lessinit$greater$default$").toInt
          }
          .toSet

      val defaults = companionDefaultIndexes ++ ctorDefaultIndexes

      ctor.getParameters.zipWithIndex.toList.map { case (param, idx) =>
        val paramNum  = idx + 1
        val scalaType = simplifyType(param.getParameterizedType.getTypeName)
        FieldFact(
          name = param.getName,
          scalaType = scalaType,
          required = !defaults.contains(paramNum)
        )
      }

  private def scanConfigExamples(): Map[String, List[String]] =
    val configDir = repoRoot.resolve("config")
    val cueFiles  = Files
      .list(configDir)
      .iterator()
      .asScala
      .filter(p => Files.isRegularFile(p) && p.getFileName.toString.endsWith(".cue"))
      .toList
      .sortBy(_.getFileName.toString)

    val typePattern = """type:\s*"([A-Za-z0-9]+)"""".r
    val pairs       = cueFiles.flatMap { path =>
      val rel     = repoRoot.relativize(path).toString
      val content = Files.readString(path)
      val types   = typePattern.findAllMatchIn(content).map(_.group(1)).toSet
      val hasRef  = content.contains("remote:")
      val all     = if hasRef then types + "Ref" else types
      all.toList.map(t => t -> rel)
    }
    pairs.groupMap(_._1)(_._2).view.mapValues(_.sorted).toMap

  private def verifyHealthSemantics(): IO[Unit] =
    val up   = stubRemote(true)
    val down = stubRemote(false)
    for
      denyH <- Deny.healthCheck.get
      _     <- IO(assertEquals(denyH, true, "Deny must always be healthy"))

      lbAny <- LoadBalancer(Map(up -> 1, down -> 1)).flatMap(_.healthCheck.get)
      lbAll <- LoadBalancer(Map(down -> 1)).flatMap(_.healthCheck.get)
      _     <- IO(assertEquals(lbAny, true, "LoadBalancer must be healthy when any child is healthy"))
      _     <- IO(assertEquals(lbAll, false, "LoadBalancer must be unhealthy when all children are unhealthy"))

      fbAny <- Fallback(down, up).healthCheck.get
      fbOff <- Fallback(down, down).healthCheck.get
      _     <- IO(assertEquals(fbAny, true, "FallBack must be healthy when either child is healthy"))
      _     <- IO(assertEquals(fbOff, false, "FallBack must be unhealthy when both children are unhealthy"))

      foAll <- Failover(up, down, FailoverHealthMode.All).healthCheck.get
      foAny <- Failover(up, down, FailoverHealthMode.Any).healthCheck.get
      _     <- IO(assertEquals(foAll, false, "Failover(All) must require both primary and secondary"))
      _     <- IO(assertEquals(foAny, true, "Failover(Any) must succeed when either is healthy"))

      swAlways <- Switch.method(IndexedSeq.empty, down, SwitchHealthMode.AlwaysEnabled).healthCheck.get
      swAny    <- Switch.method(IndexedSeq(RpcMethod("m") -> up), down, SwitchHealthMode.AnyHealthy).healthCheck.get
      swAll    <- Switch.method(IndexedSeq(RpcMethod("m") -> up), down, SwitchHealthMode.AllHealthy).healthCheck.get
      _        <- IO(assertEquals(swAlways, true))
      _        <- IO(assertEquals(swAny, true))
      _        <- IO(assertEquals(swAll, false))

      qpAlways <- Switch.queryParam("k", Map.empty, down, SwitchHealthMode.AlwaysEnabled).healthCheck.get
      qpAny    <- Switch.queryParam("k", Map("v" -> up), down, SwitchHealthMode.AnyHealthy).healthCheck.get
      qpAll    <- Switch.queryParam("k", Map("v" -> up), down, SwitchHealthMode.AllHealthy).healthCheck.get
      _        <- IO(assertEquals(qpAlways, true))
      _        <- IO(assertEquals(qpAny, true))
      _        <- IO(assertEquals(qpAll, false))

      rwUp   <- Rewrite(up, Map.empty).healthCheck.get
      rwDown <- Rewrite(down, Map.empty).healthCheck.get
      _      <- IO(assertEquals((rwUp, rwDown), (true, false)))

      mfUp   <- MethodFilter(up, MethodFilterMode.Allow, List("eth_.*")).healthCheck.get
      mfDown <- MethodFilter(down, MethodFilterMode.Allow, List("eth_.*")).healthCheck.get
      _      <- IO(assertEquals((mfUp, mfDown), (true, false)))

      cache = ResponseCache.make(CacheDesc(1024L))
      caUp   <- new Cached(up, cache, 5.seconds, "c").healthCheck.get
      caDown <- new Cached(down, cache, 5.seconds, "c").healthCheck.get
      _      <- IO(assertEquals((caUp, caDown), (true, false)))

      coUp   <- Coalesce.make(up, "co").flatMap(_.healthCheck.get)
      coDown <- Coalesce.make(down, "co").flatMap(_.healthCheck.get)
      _      <- IO(assertEquals((coUp, coDown), (true, false)))

      admitAll = new BackpressureStrategy:
        override def acquire(cost: Long): IO[Admission] = IO.pure(Admission.Admitted)
      bpUp   <- new Backpressure(up, admitAll).healthCheck.get
      bpDown <- new Backpressure(down, admitAll).healthCheck.get
      _      <- IO(assertEquals((bpUp, bpDown), (true, false)))

      inUp   <- Instrumented("i", Layer.Backend, Instruments.noop, up).healthCheck.get
      inDown <- Instrumented("i", Layer.Backend, Instruments.noop, down).healthCheck.get
      _      <- IO(assertEquals((inUp, inDown), (true, false)))
    yield ()

  private def verifyTomlRoundTrip(tomlType: String, sampleBackendToml: String): Unit =
    val fullToml =
      s"""|[remote.backends]
          |leaf = { type = "HttpEndpoint", name = "leaf", uri = "http://localhost:8545" }
          |target = $sampleBackendToml
          |
          |[remote.frontends]
          |"/" = { httpPath = "/", remote = "target" }
          |""".stripMargin
    val parsed = parseToml(fullToml)
    assert(parsed.isRight, s"TOML round-trip failed for $tomlType: $parsed")

  private lazy val extractedRemotes: List[RemoteFact] =
    val examplesByType = scanConfigExamples()
    val specs: List[(String, String, Class[?], String, String, Boolean, Boolean, String, String, String)] = List(
      (
        "Ref",
        "ref",
        classOf[RemoteDesc.Ref],
        "reference",
        "ResolvedAtBuildTime",
        true,
        true,
        "src/main/scala/lobster/SimpleInterpreter.scala",
        "src/test/scala/lobster/config/LobsterDescMultiParsingTest.scala",
        """{ type = "Ref", name = "leaf" }"""
      ),
      (
        "HttpEndpoint",
        "http-endpoint",
        classOf[RemoteDesc.HttpEndpoint],
        "leaf",
        "Configurable",
        true,
        true,
        "src/main/scala/lobster/remotes/HttpRemote.scala",
        "src/test/scala/lobster/remotes/Http4sRemoteTest.scala",
        """{ type = "HttpEndpoint", name = "n", uri = "http://localhost:8545" }"""
      ),
      (
        "WsEndpoint",
        "ws-endpoint",
        classOf[RemoteDesc.WsEndpoint],
        "leaf",
        "Configurable",
        true,
        true,
        "src/main/scala/lobster/remotes/WsRemote.scala",
        "src/test/scala/lobster/proxy/WsIntegrationTest.scala",
        """{ type = "WsEndpoint", name = "w", uri = "ws://localhost:8546" }"""
      ),
      (
        "LoadBalancer",
        "load-balancer",
        classOf[RemoteDesc.LoadBalancer],
        "routing",
        "AnyOfChildren",
        true,
        true,
        "src/main/scala/lobster/remotes/LoadBalancer.scala",
        "src/test/scala/lobster/remotes/LoadBalancerTest.scala",
        """{ type = "LoadBalancer", remotes = [{ remote = "leaf", weight = 1 }] }"""
      ),
      (
        "FallBack",
        "fallback",
        classOf[RemoteDesc.FallBack],
        "resilience",
        "AnyOfChildren",
        true,
        true,
        "src/main/scala/lobster/remotes/Fallback.scala",
        "src/test/scala/lobster/remotes/FallbackTest.scala",
        """{ type = "FallBack", primary = "leaf", fallback = "leaf" }"""
      ),
      (
        "JrpcFailover",
        "jrpc-failover",
        classOf[RemoteDesc.Failover],
        "resilience",
        "Configurable",
        true,
        true,
        "src/main/scala/lobster/remotes/Failover.scala",
        "src/test/scala/lobster/remotes/FailoverTest.scala",
        """{ type = "JrpcFailover", primary = "leaf", fallback = "leaf" }"""
      ),
      (
        "Switch",
        "switch",
        classOf[RemoteDesc.Switch],
        "routing",
        "Configurable",
        true,
        true,
        "src/main/scala/lobster/remotes/Switch.scala",
        "src/test/scala/lobster/remotes/SwitchOnJrpcMethodTest.scala",
        """{ type = "Switch", default = "leaf", remotes = [{ name = "eth_call", remote = "leaf" }] }"""
      ),
      (
        "QueryParamSwitch",
        "query-param-switch",
        classOf[RemoteDesc.QueryParamSwitch],
        "routing",
        "Configurable",
        true,
        true,
        "src/main/scala/lobster/remotes/Switch.scala",
        "src/test/scala/lobster/remotes/SwitchOnQueryParamTest.scala",
        """{ type = "QueryParamSwitch", key = "tier", default = "leaf", remotes = [{ value = "pro", remote = "leaf" }] }"""
      ),
      (
        "Rewrite",
        "rewrite",
        classOf[RemoteDesc.Rewrite],
        "transform",
        "DelegatesToChild",
        true,
        true,
        "src/main/scala/lobster/remotes/Rewrite.scala",
        "src/test/scala/lobster/config/LobsterDescMultiParsingTest.scala",
        """{ type = "Rewrite", remote = "leaf", mapping = { "a" = "b" } }"""
      ),
      (
        "Instrumented",
        "instrumented",
        classOf[RemoteDesc.Instrumented],
        "observability",
        "DelegatesToChild",
        true,
        true,
        "src/main/scala/lobster/remotes/Instrumented.scala",
        "src/test/scala/lobster/remotes/PerMethodMetricsTest.scala",
        """{ type = "Instrumented", name = "obs", remote = "leaf" }"""
      ),
      (
        "Cache",
        "cache",
        classOf[RemoteDesc.Cache],
        "performance",
        "DelegatesToChild",
        true,
        true,
        "src/main/scala/lobster/remotes/Cached.scala",
        "src/test/scala/lobster/remotes/CachedTest.scala",
        """{ type = "Cache", name = "c", ttl = "10s", remote = "leaf" }"""
      ),
      (
        "Coalesce",
        "coalesce",
        classOf[RemoteDesc.Coalesce],
        "performance",
        "DelegatesToChild",
        false,
        true,
        "src/main/scala/lobster/remotes/Coalesce.scala",
        "src/test/scala/lobster/remotes/CoalesceTest.scala",
        """{ type = "Coalesce", name = "co", remote = "leaf" }"""
      ),
      (
        "Backpressure",
        "backpressure",
        classOf[RemoteDesc.Backpressure],
        "resilience",
        "DelegatesToChild",
        true,
        true,
        "src/main/scala/lobster/remotes/Backpressure.scala",
        "src/test/scala/lobster/remotes/BackpressureTest.scala",
        """{ type = "Backpressure", name = "bp", remote = "leaf", strategy = { type = "TokenBucket", capacity = 10, refresh = { interval = "1m" } } }"""
      ),
      (
        "Deny",
        "deny",
        RemoteDesc.Deny.getClass,
        "policy",
        "AlwaysEnabled",
        true,
        true,
        "src/main/scala/lobster/remotes/Deny.scala",
        "src/test/scala/lobster/remotes/DenyTest.scala",
        """{ type = "Deny" }"""
      ),
      (
        "MethodFilter",
        "method-filter",
        classOf[RemoteDesc.MethodFilter],
        "policy",
        "DelegatesToChild",
        true,
        true,
        "src/main/scala/lobster/remotes/MethodFilter.scala",
        "src/test/scala/lobster/remotes/MethodFilterTest.scala",
        """{ type = "MethodFilter", mode = "Allow", methods = ["eth_.*"], remote = "leaf" }"""
      )
    )

    specs.map { case (tomlType, slug, cls, category, health, ws, batch, src, testSrc, sampleToml) =>
      assert(Files.exists(repoRoot.resolve(src)), s"Missing source file for $tomlType: $src")
      assert(Files.exists(repoRoot.resolve(testSrc)), s"Missing test file for $tomlType: $testSrc")
      verifyTomlRoundTrip(tomlType, sampleToml)
      RemoteFact(
        tomlType = tomlType,
        slug = slug,
        scalaClass = s"RemoteDesc.${cls.getSimpleName.stripSuffix("$")}",
        category = category,
        healthSemantics = health,
        supportsWs = ws,
        supportsBatch = batch,
        fields = extractFields(cls),
        source = src,
        testSource = testSrc,
        exampleConfigs = examplesByType.getOrElse(tomlType, Nil)
      )
    }

  private def extractMetrics(): List[MetricFact] =
    val srcRoot = repoRoot.resolve("src/main/scala")
    val files   = Files
      .walk(srcRoot)
      .iterator()
      .asScala
      .filter(p => Files.isRegularFile(p) && p.toString.endsWith(".scala"))
      .toList
      .sortBy(_.toString)

    val metricRegex =
      """(?s)\.(counter|gauge|observableGauge|histogram)\[[^\]]+\]\(\s*s?"(lobster_[a-z0-9_]+)"\s*\)\s*\.withDescription\(\s*((?:"[^"]*"\s*\+?\s*)+)\)\s*\.withUnit\(\s*"([^"]+)"\s*\)""".r
    val stringLiteral = """"([^"]*)"""".r

    files
      .flatMap { path =>
        val content = Files.readString(path)
        val relPath = repoRoot.relativize(path).toString
        metricRegex.findAllMatchIn(content).toList.map { m =>
          val lineNum = content.substring(0, m.start).count(_ == '\n') + 1
          val desc    = stringLiteral.findAllMatchIn(m.group(3)).map(_.group(1)).mkString
          MetricFact(
            name = m.group(2),
            kind = m.group(1),
            unit = m.group(4),
            description = desc,
            source = s"$relPath:$lineNum"
          )
        }
      }
      .sortBy(_.name)

  private def extractExamples(): List[ExampleConfigFact] =
    val configDir = repoRoot.resolve("config")
    Files
      .list(configDir)
      .iterator()
      .asScala
      .filter(p => Files.isRegularFile(p) && p.getFileName.toString.endsWith(".cue"))
      .toList
      .sortBy(_.getFileName.toString)
      .map { path =>
        val name     = path.getFileName.toString.stripSuffix(".cue")
        val lines    = Files.readAllLines(path).asScala.toList
        val comments = lines
          .dropWhile(l => l.startsWith("// SPDX-") || l.trim == "//" || l.trim.isEmpty)
          .takeWhile(_.trim.startsWith("//"))
          .map(_.trim.stripPrefix("//").trim)
          .filter(_.nonEmpty)
        val summary = if comments.nonEmpty then comments.mkString(" ") else s"Typed CUE topology example: $name."
        ExampleConfigFact(
          name = name,
          cuePath = repoRoot.relativize(path).toString,
          summary = summary
        )
      }

  private def inlineRefs(desc: RemoteDesc, backends: Map[String, RemoteDesc]): RemoteDesc = desc match
    case RemoteDesc.Ref(name) =>
      val target = backends.getOrElse(name, throw new IllegalStateException(s"Undefined backend ref: $name"))
      inlineRefs(target, backends)
    case lb: RemoteDesc.LoadBalancer =>
      lb.copy(remotes = lb.remotes.map(w => w.copy(remote = inlineRefs(w.remote, backends))))
    case fb: RemoteDesc.FallBack =>
      fb.copy(primary = inlineRefs(fb.primary, backends), fallback = inlineRefs(fb.fallback, backends))
    case fo: RemoteDesc.Failover =>
      fo.copy(primary = inlineRefs(fo.primary, backends), fallback = inlineRefs(fo.fallback, backends))
    case sw: RemoteDesc.Switch =>
      sw.copy(
        remotes = sw.remotes.map(b => b.copy(remote = inlineRefs(b.remote, backends))),
        default = inlineRefs(sw.default, backends)
      )
    case qp: RemoteDesc.QueryParamSwitch =>
      qp.copy(
        remotes = qp.remotes.map(b => b.copy(remote = inlineRefs(b.remote, backends))),
        default = inlineRefs(qp.default, backends)
      )
    case rw: RemoteDesc.Rewrite      => rw.copy(remote = inlineRefs(rw.remote, backends))
    case in: RemoteDesc.Instrumented => in.copy(remote = inlineRefs(in.remote, backends))
    case ca: RemoteDesc.Cache        => ca.copy(remote = inlineRefs(ca.remote, backends))
    case co: RemoteDesc.Coalesce     => co.copy(remote = inlineRefs(co.remote, backends))
    case bp: RemoteDesc.Backpressure => bp.copy(remote = inlineRefs(bp.remote, backends))
    case mf: RemoteDesc.MethodFilter => mf.copy(remote = inlineRefs(mf.remote, backends))
    case leaf                        => leaf

  private def stripSpdxHeader(toml: String): String =
    toml.linesIterator
      .dropWhile(l => l.startsWith("# SPDX-") || l.trim == "#" || l.trim.isEmpty)
      .mkString("\n")
      .trim

  private def extractUseCases(): List[UseCaseFact] =
    val featured: List[(String, String, String)] = List(
      ("load-balancer", "Load balancing", "Spread JSON-RPC traffic across multiple backend services with weights."),
      ("method-routing", "Method routing", "Route specific RPC methods to dedicated backends and keep a default pool."),
      (
        "health-checks",
        "Health & fallback",
        "Run periodic JSON-RPC probes on a primary backend and switch to a backup on error."
      ),
      ("cached", "Response caching", "Cache successful responses in memory with a TTL and a global byte budget."),
      (
        "backpressure",
        "Rate limiting",
        "Protect an upstream quota with a phase-aligned token bucket that replies HTTP 429."
      ),
      (
        "websocket",
        "HTTP + WebSocket",
        "Serve HTTP and WebSocket clients on one frontend and route subscriptions to WebSocket."
      ),
      ("method-filter", "Method filtering", "Allow or block RPC method namespaces with regex rules and return -32601.")
    )
    featured.map { case (name, title, summary) =>
      val tomlPath = repoRoot.resolve(s"config/gen/$name.toml")
      assert(Files.exists(tomlPath), s"Missing generated TOML for use case $name: $tomlPath")
      val rawToml = Files.readString(tomlPath)
      val parsed  = parseToml(rawToml) match
        case Right(desc) => desc
        case Left(err)   => throw new IllegalStateException(s"Failed to parse $tomlPath: $err")
      val firstFrontend = parsed.remote.frontends.toList.sortBy(_._1).head._2
      val resolvedTree  = inlineRefs(firstFrontend.remote, parsed.remote.backends)
      val mermaid       = Flowchart(resolvedTree)
      UseCaseFact(
        name = name,
        title = title,
        summary = summary,
        cuePath = s"config/$name.cue",
        toml = stripSpdxHeader(rawToml),
        mermaid = mermaid
      )
    }

  private def verifyAdminEndpoints(): IO[List[AdminEndpointFact]] =
    val healthyFrontends = Map(Uri.Path.unsafeFromString("/eth") -> Frontend(stubRemote(true), None))
    val routes           = LobsterServer.multiAdminRoutes(healthyFrontends).orNotFound
    for
      healthz   <- routes.run(Request[IO](Method.GET, uri"/admin/probes/healthz"))
      health    <- routes.run(Request[IO](Method.GET, uri"/admin/probes/health"))
      flowchart <- routes.run(Request[IO](Method.GET, uri"/eth/admin/flowchart"))
      _         <- IO(assertEquals(healthz.status, Status.Ok))
      _         <- IO(assertEquals(health.status, Status.Ok))
      _         <- IO(assertEquals(flowchart.status, Status.Ok))
    yield List(
      AdminEndpointFact(
        method = "GET",
        path = "/admin/probes/healthz",
        scope = "root",
        description = "Liveness probe; always returns HTTP 200 OK.",
        source = "src/main/scala/lobster/LobsterServer.scala"
      ),
      AdminEndpointFact(
        method = "GET",
        path = "/admin/probes/health",
        scope = "root",
        description = "Readiness probe across all frontends (any healthy -> 200, none healthy -> 503).",
        source = "src/main/scala/lobster/LobsterServer.scala"
      ),
      AdminEndpointFact(
        method = "GET",
        path = "/<frontend>/admin/probes/healthz",
        scope = "frontend",
        description = "Per-frontend liveness probe; always returns HTTP 200 OK.",
        source = "src/main/scala/lobster/LobsterServer.scala"
      ),
      AdminEndpointFact(
        method = "GET",
        path = "/<frontend>/admin/probes/health",
        scope = "frontend",
        description = "Per-frontend readiness probe evaluating that frontend's remote health check.",
        source = "src/main/scala/lobster/LobsterServer.scala"
      ),
      AdminEndpointFact(
        method = "GET",
        path = "/<frontend>/admin/flowchart",
        scope = "frontend",
        description = "Renders an HTML page with a Mermaid flowchart of that frontend's resolved remote topology.",
        source = "src/main/scala/lobster/LobsterServer.scala"
      )
    )

  private def errorCodeFacts: List[ErrorCodeFact] = List(
    ErrorCodeFact("ParseError", JrpcErrors.ParseError, "jsonrpc-2.0", "src/main/scala/lobster/JrpcErrors.scala"),
    ErrorCodeFact(
      "InvalidRequest",
      JrpcErrors.InvalidRequest,
      "jsonrpc-2.0",
      "src/main/scala/lobster/JrpcErrors.scala"
    ),
    ErrorCodeFact(
      "MethodNotFound",
      JrpcErrors.MethodNotFound,
      "jsonrpc-2.0",
      "src/main/scala/lobster/JrpcErrors.scala"
    ),
    ErrorCodeFact("InternalError", JrpcErrors.InternalError, "jsonrpc-2.0", "src/main/scala/lobster/JrpcErrors.scala"),
    ErrorCodeFact(
      "RateLimitExhausted",
      JrpcErrors.RateLimitExhausted,
      "lobster",
      "src/main/scala/lobster/JrpcErrors.scala"
    )
  )

  private def q(value: String): String =
    "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\""

  private def remotesToJson(remotes: List[RemoteFact]): Json =
    Json.obj(
      "remotes" -> Json.obj(remotes.sortBy(_.tomlType).map { r =>
        r.tomlType -> Json.obj(
          "tomlType"        -> Json.fromString(r.tomlType),
          "slug"            -> Json.fromString(r.slug),
          "scalaClass"      -> Json.fromString(r.scalaClass),
          "category"        -> Json.fromString(r.category),
          "healthSemantics" -> Json.fromString(r.healthSemantics),
          "supportsWs"      -> Json.fromBoolean(r.supportsWs),
          "supportsBatch"   -> Json.fromBoolean(r.supportsBatch),
          "fields"          -> Json.fromValues(
            r.fields.map(f =>
              Json.obj(
                "name"      -> Json.fromString(f.name),
                "scalaType" -> Json.fromString(f.scalaType),
                "required"  -> Json.fromBoolean(f.required)
              )
            )
          ),
          "source"         -> Json.fromString(r.source),
          "testSource"     -> Json.fromString(r.testSource),
          "exampleConfigs" -> Json.fromValues(r.exampleConfigs.map(Json.fromString))
        )
      }*)
    )

  private def renderRemotesCue(remotes: List[RemoteFact]): String =
    val entries = remotes.sortBy(_.tomlType).map { r =>
      val fieldsStr =
        if r.fields.isEmpty then "[]"
        else
          r.fields
            .map(f => s"\t\t\t{name: ${q(f.name)}, scalaType: ${q(f.scalaType)}, required: ${f.required}},")
            .mkString("[\n", "\n", "\n\t\t]")
      val examplesStr =
        if r.exampleConfigs.isEmpty then "[]"
        else r.exampleConfigs.map(q).mkString("[", ", ", "]")
      s"""\t${r.tomlType}: {
         |\t\ttomlType:        ${q(r.tomlType)}
         |\t\tslug:            ${q(r.slug)}
         |\t\tscalaClass:      ${q(r.scalaClass)}
         |\t\tcategory:        ${q(r.category)}
         |\t\thealthSemantics: ${q(r.healthSemantics)}
         |\t\tsupportsWs:      ${r.supportsWs}
         |\t\tsupportsBatch:   ${r.supportsBatch}
         |\t\tfields:          $fieldsStr
         |\t\tsource:          ${q(r.source)}
         |\t\ttestSource:      ${q(r.testSource)}
         |\t\texampleConfigs:  $examplesStr
         |\t}""".stripMargin
    }
    s"""// SPDX-FileCopyrightText: 2026 Ledger SAS
       |//
       |// SPDX-License-Identifier: Apache-2.0
       |
       |// @generated: L1 remote facts extracted from compiled RemoteDesc types and live tests.
       |// @ref: @/src/test/scala/lobster/polaris/LobsterKbExportSpec.scala
       |// @ref: $$> $regenCommand
       |package remotes
       |
       |remotesCatalog: remotes: {
       |${entries.mkString("\n")}
       |}
       |""".stripMargin

  private def serverToJson(
      defaults: LobsterDesc,
      errors: List[ErrorCodeFact],
      metrics: List[MetricFact],
      adminEndpoints: List[AdminEndpointFact],
      examples: List[ExampleConfigFact],
      useCases: List[UseCaseFact]
  ): Json =
    Json.obj(
      "defaults" -> Json.obj(
        "host"                 -> Json.fromString(defaults.host.toString),
        "port"                 -> Json.fromInt(defaults.port.value),
        "adminHost"            -> Json.fromString(defaults.adminHost.toString),
        "adminPort"            -> Json.fromInt(defaults.adminPort.value),
        "log"                  -> Json.fromString(defaults.log.name.toUpperCase),
        "telemetry"            -> Json.fromString(defaults.telemetry.toString),
        "parsing"              -> Json.fromString(defaults.parsing.toString),
        "cacheMaxBytes"        -> Json.fromLong(defaults.cache.maxBytes),
        "maxIncomingBatchSize" -> Json.fromInt(defaults.maxIncomingBatchSize)
      ),
      "errorCodes" -> Json.fromValues(
        errors.map(e =>
          Json.obj(
            "name"   -> Json.fromString(e.name),
            "code"   -> Json.fromInt(e.code),
            "origin" -> Json.fromString(e.origin),
            "source" -> Json.fromString(e.source)
          )
        )
      ),
      "metrics" -> Json.fromValues(
        metrics.map(m =>
          Json.obj(
            "name"        -> Json.fromString(m.name),
            "kind"        -> Json.fromString(m.kind),
            "unit"        -> Json.fromString(m.unit),
            "description" -> Json.fromString(m.description),
            "source"      -> Json.fromString(m.source)
          )
        )
      ),
      "adminEndpoints" -> Json.fromValues(
        adminEndpoints.map(a =>
          Json.obj(
            "method"      -> Json.fromString(a.method),
            "path"        -> Json.fromString(a.path),
            "scope"       -> Json.fromString(a.scope),
            "description" -> Json.fromString(a.description),
            "source"      -> Json.fromString(a.source)
          )
        )
      ),
      "examples" -> Json.fromValues(
        examples.map(ex =>
          Json.obj(
            "name"    -> Json.fromString(ex.name),
            "cuePath" -> Json.fromString(ex.cuePath),
            "summary" -> Json.fromString(ex.summary)
          )
        )
      ),
      "useCases" -> Json.fromValues(
        useCases.map(uc =>
          Json.obj(
            "name"    -> Json.fromString(uc.name),
            "title"   -> Json.fromString(uc.title),
            "summary" -> Json.fromString(uc.summary),
            "cuePath" -> Json.fromString(uc.cuePath),
            "toml"    -> Json.fromString(uc.toml),
            "mermaid" -> Json.fromString(uc.mermaid)
          )
        )
      )
    )

  private def renderServerCue(
      defaults: LobsterDesc,
      errors: List[ErrorCodeFact],
      metrics: List[MetricFact],
      adminEndpoints: List[AdminEndpointFact],
      examples: List[ExampleConfigFact],
      useCases: List[UseCaseFact]
  ): String =
    val errorsBlock = errors
      .map(e => s"\t\t{name: ${q(e.name)}, code: ${e.code}, origin: ${q(e.origin)}, source: ${q(e.source)}},")
      .mkString("\n")
    val metricsBlock = metrics
      .map(m =>
        s"\t\t{name: ${q(m.name)}, kind: ${q(m.kind)}, unit: ${q(m.unit)}, description: ${q(m.description)}, source: ${q(m.source)}},"
      )
      .mkString("\n")
    val adminBlock = adminEndpoints
      .map(a =>
        s"\t\t{method: ${q(a.method)}, path: ${q(a.path)}, scope: ${q(a.scope)}, description: ${q(a.description)}, source: ${q(a.source)}},"
      )
      .mkString("\n")
    val examplesBlock = examples
      .map(ex => s"\t\t{name: ${q(ex.name)}, cuePath: ${q(ex.cuePath)}, summary: ${q(ex.summary)}},")
      .mkString("\n")
    val useCasesBlock = useCases
      .map(uc =>
        s"\t\t{name: ${q(uc.name)}, title: ${q(uc.title)}, summary: ${q(uc.summary)}, cuePath: ${q(uc.cuePath)}, toml: ${q(uc.toml)}, mermaid: ${q(uc.mermaid)}},"
      )
      .mkString("\n")

    s"""// SPDX-FileCopyrightText: 2026 Ledger SAS
       |//
       |// SPDX-License-Identifier: Apache-2.0
       |
       |// @generated: L1 server, error, metric, admin-endpoint, and example facts extracted from Scala.
       |// @ref: @/src/test/scala/lobster/polaris/LobsterKbExportSpec.scala
       |// @ref: $$> $regenCommand
       |package server
       |
       |serverCatalog: {
       |\tdefaults: {
       |\t\thost:                 ${q(defaults.host.toString)}
       |\t\tport:                 ${defaults.port.value}
       |\t\tadminHost:            ${q(defaults.adminHost.toString)}
       |\t\tadminPort:            ${defaults.adminPort.value}
       |\t\tlog:                  ${q(defaults.log.name.toUpperCase)}
       |\t\ttelemetry:            ${q(defaults.telemetry.toString)}
       |\t\tparsing:              ${q(defaults.parsing.toString)}
       |\t\tcacheMaxBytes:        ${defaults.cache.maxBytes}
       |\t\tmaxIncomingBatchSize: ${defaults.maxIncomingBatchSize}
       |\t}
       |\terrorCodes: [
       |$errorsBlock
       |\t]
       |\tmetrics: [
       |$metricsBlock
       |\t]
       |\tadminEndpoints: [
       |$adminBlock
       |\t]
       |\texamples: [
       |$examplesBlock
       |\t]
       |\tuseCases: [
       |$useCasesBlock
       |\t]
       |}
       |""".stripMargin

  private def exportCheckedIn(pkgDir: String, expr: String): Json =
    val out =
      Process(Seq("cue", "export", s"./$pkgDir", "-e", expr, "--out", "json"), repoRoot.toFile).!!
    parseJson(out).getOrElse(throw new IllegalStateException(s"cue export produced invalid JSON: $out"))

  test("live Remote implementations satisfy declared health semantics") {
    verifyHealthSemantics()
  }

  test("remotes.gen.cue and server.gen.cue match compiled Scala facts and pass CUE cogen rules") {
    val defaults = LobsterDesc(TopologyDesc(Map.empty, Map.empty))
    val remotes  = extractedRemotes
    val metrics  = extractMetrics()
    val examples = extractExamples()
    val useCases = extractUseCases()
    val errors   = errorCodeFacts

    verifyAdminEndpoints().flatMap { adminEndpoints =>
      if sys.props.contains("lobster.kb.regen") || sys.env.contains("LOBSTER_KB_REGEN") then
        IO.blocking {
          Files.writeString(repoRoot.resolve(remotesExportPath), renderRemotesCue(remotes))
          Files.writeString(
            repoRoot.resolve(serverExportPath),
            renderServerCue(defaults, errors, metrics, adminEndpoints, examples, useCases)
          )
          val _ = Process(Seq("cue", "fmt", remotesExportPath, serverExportPath), repoRoot.toFile).!!
        }
      else
        IO.blocking {
          assertEquals(
            remotesToJson(remotes),
            exportCheckedIn(remotesPkgDir, "remotesCatalog"),
            s"$remotesExportPath is stale -- regenerate with: $regenCommand"
          )
          assertEquals(
            serverToJson(defaults, errors, metrics, adminEndpoints, examples, useCases),
            exportCheckedIn(serverPkgDir, "serverCatalog"),
            s"$serverExportPath is stale -- regenerate with: $regenCommand"
          )
          val vetExit = Process(Seq("cue", "vet", "./polaris/kb/...", "-c"), repoRoot.toFile).!
          assertEquals(vetExit, 0, "cue vet ./polaris/kb/... -c failed")
        }
    }
  }
