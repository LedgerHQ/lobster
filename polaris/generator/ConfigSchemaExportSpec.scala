// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.polaris

import cats.effect.IO
import io.circe.Json
import io.circe.parser.parse as parseJson
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import lobster.*
import lobster.desc.*
import munit.CatsEffectSuite
import scala.compiletime.constValueTuple
import scala.deriving.Mirror
import scala.sys.process.*

// @what: Extracts L1 config descriptor, union, and enum facts from compiled Scala types into
//        polaris/kb/config/checks/schema.gen.cue. Verification against CUE schemas lives in config.rules.cue.
// @ref: @/polaris/kb/config/checks/schema.cue
// @ref: @/polaris/kb/config/checks/schema.gen.cue
// @ref: @/polaris/kb/config/checks/config.rules.cue
final class ConfigSchemaExportSpec extends CatsEffectSuite:

  private val repoRoot: Path =
    LazyList
      .iterate(Paths.get("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .find(path => Files.exists(path.resolve("build.sbt")))
      .getOrElse(throw new IllegalStateException("could not locate repo root (no build.sbt found upward)"))

  private val configPkgDir     = "polaris/kb/config/checks"
  private val configExportPath = s"$configPkgDir/schema.gen.cue"
  private val regenCommand     = "mise run docs:gen"

  private case class ConfigFieldFact(name: String, scalaType: String, required: Boolean)
  private case class ConfigStructFact(
      cueDef: String,
      scalaClass: String,
      discriminator: Option[String],
      fields: List[ConfigFieldFact]
  )

  private inline def sealedSubtypeNames[A](using m: Mirror.SumOf[A]): List[String] =
    constValueTuple[m.MirroredElemLabels].toList.map(_.toString)

  private lazy val scalaRemoteValueSubtypes: List[String]       = sealedSubtypeNames[RemoteDesc.Value]
  private lazy val scalaLoadBalancerSubtypes: List[String]      = sealedSubtypeNames[LoadBalancerStrategyDesc]
  private lazy val scalaBackpressureSubtypes: List[String]      = sealedSubtypeNames[BackpressureStrategyDesc]
  private lazy val scalaHealthCheckSubtypes: List[String]       = sealedSubtypeNames[HealthCheckDesc]
  private lazy val scalaHealthCheckActionSubtypes: List[String] = sealedSubtypeNames[HealthCheckActionDesc]

  private def simplifyType(raw: String): String =
    val cleaned = raw
      .replace("scala.collection.immutable.", "")
      .replace("scala.concurrent.duration.", "")
      .replace("scala.", "")
      .replace("java.lang.", "")
      .replace("java.time.", "")
      .replace("com.comcast.ip4s.", "")
      .replace("org.http4s.", "")
      .replace("lobster.desc.", "")
      .replace("lobster.", "")
      .replace("<Integer>", "<Int>")
    cleaned match
      case "int"     => "Int"
      case "long"    => "Long"
      case "boolean" => "Boolean"
      case other     => other

  private def extractFields(cls: Class[?]): List[ConfigFieldFact] =
    val ctor = cls.getConstructors
      .maxByOption(_.getParameterCount)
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
      ConfigFieldFact(
        name = param.getName,
        scalaType = scalaType,
        required = !defaults.contains(paramNum)
      )
    }

  private lazy val extractedStructs: List[ConfigStructFact] =
    val specs: List[(String, Class[?], Option[String])] = List(
      ("#LobsterConfig", classOf[LobsterDesc], None),
      ("#Topology", classOf[TopologyDesc], None),
      ("#Frontend", classOf[FrontendDesc], None),
      ("#RpcErrorLog", classOf[FrontendRpcErrorLogDesc], None),
      ("#UserAgent", classOf[UserAgentDesc], None),
      ("#SamplerConfig", classOf[SamplerDesc], None),
      ("#WireRequest", classOf[WireRequest], None),
      ("#Periodic", classOf[HealthCheckDesc.Periodic], Some("Periodic")),
      ("#CheckHttp", classOf[HealthCheckActionDesc.CheckHttp], Some("CheckHttp")),
      ("#CheckJrpc", classOf[HealthCheckActionDesc.CheckJrpc], Some("CheckJrpc")),
      ("#CheckJrpcWs", classOf[HealthCheckActionDesc.CheckJrpcWs], Some("CheckJrpcWs")),
      ("#WeightedRemote", classOf[WeightedRemote], None),
      ("#SwitchBranch", classOf[SwitchBranch], None),
      ("#QueryParamBranch", classOf[QueryParamBranch], None),
      ("#ParamBranch", classOf[ParamBranch], None),
      ("#HttpEndpoint", classOf[RemoteDesc.HttpEndpoint], Some("HttpEndpoint")),
      ("#WsEndpoint", classOf[RemoteDesc.WsEndpoint], Some("WsEndpoint")),
      ("#LoadBalancer", classOf[RemoteDesc.LoadBalancer], Some("LoadBalancer")),
      ("#WeightedRoundRobin", classOf[LoadBalancerStrategyDesc.WeightedRoundRobin], Some("WeightedRoundRobin")),
      ("#PeakEwma", classOf[LoadBalancerStrategyDesc.PeakEwma], Some("PeakEwma")),
      ("#FallBack", classOf[RemoteDesc.FallBack], Some("FallBack")),
      ("#Mirror", classOf[RemoteDesc.Mirror], Some("Mirror")),
      ("#JrpcFailover", classOf[RemoteDesc.Failover], Some("JrpcFailover")),
      ("#Switch", classOf[RemoteDesc.Switch], Some("Switch")),
      ("#QueryParamSwitch", classOf[RemoteDesc.QueryParamSwitch], Some("QueryParamSwitch")),
      ("#ParamSwitch", classOf[RemoteDesc.ParamSwitch], Some("ParamSwitch")),
      ("#Rewrite", classOf[RemoteDesc.Rewrite], Some("Rewrite")),
      ("#Instrumented", classOf[RemoteDesc.Instrumented], Some("Instrumented")),
      ("#Cache", classOf[RemoteDesc.Cache], Some("Cache")),
      ("#Backpressure", classOf[RemoteDesc.Backpressure], Some("Backpressure")),
      ("#OutlierDetection", classOf[RemoteDesc.OutlierDetection], Some("OutlierDetection")),
      ("#Store", classOf[StoreDesc], None),
      ("#StoreBackpressure", classOf[StoreBackpressureDesc], None),
      ("#Memory", classOf[StoreStrategyDesc.Memory], Some("Memory")),
      ("#Postgresql", classOf[StoreStrategyDesc.Postgresql], Some("Postgresql")),
      ("#Deny", classOf[RemoteDesc.Deny], Some("Deny")),
      ("#MethodFilter", classOf[RemoteDesc.MethodFilter], Some("MethodFilter")),
      ("#RefreshConfig", classOf[RefreshConfig], None),
      ("#TokenBucket", classOf[BackpressureStrategyDesc.TokenBucket], Some("TokenBucket"))
    )

    // Singleton enum cases have no constructor fields. The TOML discriminator is their only key.
    val constantChecks = List(HealthCheckDesc.AlwaysEnabled, HealthCheckDesc.AlwaysDisabled).map { check =>
      ConfigStructFact(s"#$check", s"HealthCheckDesc.$check", Some(check.toString), Nil)
    }

    constantChecks ++ specs.map { case (cueDef, cls, disc) =>
      val simpleName = cls.getName
        .stripPrefix("lobster.desc.")
        .stripPrefix("lobster.")
        .replace('$', '.')
        .stripSuffix(".")
      val fields = cueDef match
        // The custom TOML decoder supplies None when params is omitted.
        case "#WireRequest" =>
          extractFields(cls).map(f => if f.name == "params" then f.copy(required = false) else f)
        // In TOML/CUE, `remotes` lives on the parent `#LoadBalancer` table while the Scala ADT
        // carries strongly-typed `remotes` inside each `LoadBalancerStrategyDesc` subtype.
        case "#LoadBalancer" =>
          ConfigFieldFact("remotes", "List<WeightedRemote | RemoteDesc>", required = true) :: extractFields(cls)
        case "#WeightedRoundRobin" | "#PeakEwma" =>
          extractFields(cls).filterNot(_.name == "remotes")
        case _ =>
          extractFields(cls)
      ConfigStructFact(
        cueDef = cueDef,
        scalaClass = simpleName,
        discriminator = disc,
        fields = fields
      )
    }

  private lazy val extractedEnums: List[(String, List[String])] = List(
    "#Telemetry"          -> Telemetry.Enabled.values.map(_.toString).toList,
    "#ParserMode"         -> ParserMode.values.map(_.toString).toList,
    "#Version"            -> Version.values.map(_.toString).toList,
    "#RoutingMode"        -> RoutingMode.values.map(_.toString).toList,
    "#SwitchHealthMode"   -> SwitchHealthMode.values.map(_.toString).toList,
    "#FailoverHealthMode" -> FailoverHealthMode.values.map(_.toString).toList,
    "#MethodFilterMode"   -> MethodFilterMode.values.map(_.toString).toList
  )

  private lazy val extractedUnions: List[(String, List[String])] = List(
    "Remote" -> extractedStructs
      .filter(_.scalaClass.startsWith("RemoteDesc."))
      .flatMap(_.discriminator)
      .sorted,
    "LoadBalancerStrategy" -> extractedStructs
      .filter(_.scalaClass.startsWith("LoadBalancerStrategyDesc."))
      .flatMap(_.discriminator)
      .sorted,
    "StoreStrategy" -> extractedStructs
      .filter(_.scalaClass.startsWith("StoreStrategyDesc."))
      .flatMap(_.discriminator)
      .sorted,
    "BackpressureStrategy" -> extractedStructs
      .filter(_.scalaClass.startsWith("BackpressureStrategyDesc."))
      .flatMap(_.discriminator)
      .sorted,
    "HealthCheck"       -> scalaHealthCheckSubtypes.sorted,
    "HealthCheckAction" -> scalaHealthCheckActionSubtypes.sorted
  )

  private def q(value: String): String =
    "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\""

  private def catalogToJson(
      structs: List[ConfigStructFact],
      enums: List[(String, List[String])],
      unions: List[(String, List[String])]
  ): Json =
    Json.obj(
      "structs" -> Json.obj(structs.sortBy(_.cueDef).map { s =>
        val base = List(
          "cueDef"     -> Json.fromString(s.cueDef),
          "scalaClass" -> Json.fromString(s.scalaClass),
          "fields"     -> Json.fromValues(
            s.fields.map(f =>
              Json.obj(
                "name"      -> Json.fromString(f.name),
                "scalaType" -> Json.fromString(f.scalaType),
                "required"  -> Json.fromBoolean(f.required)
              )
            )
          )
        )
        val all = s.discriminator.fold(base)(d => base :+ ("discriminator" -> Json.fromString(d)))
        s.cueDef -> Json.obj(all*)
      }*),
      "enums" -> Json.obj(enums.sortBy(_._1).map { case (k, vs) =>
        k -> Json.fromValues(vs.map(Json.fromString))
      }*),
      "unions" -> Json.obj(unions.sortBy(_._1).map { case (k, vs) =>
        k -> Json.fromValues(vs.map(Json.fromString))
      }*)
    )

  private def renderConfigSchemaCue(
      structs: List[ConfigStructFact],
      enums: List[(String, List[String])],
      unions: List[(String, List[String])]
  ): String =
    val structEntries = structs.sortBy(_.cueDef).map { s =>
      val fieldsStr =
        if s.fields.isEmpty then "[]"
        else
          s.fields
            .map(f => s"\t\t\t\t{name: ${q(f.name)}, scalaType: ${q(f.scalaType)}, required: ${f.required}},")
            .mkString("[\n", "\n", "\n\t\t\t]")
      val discLine = s.discriminator.map(d => s"\n\t\t\tdiscriminator: ${q(d)}").getOrElse("")
      s"""\t\t${q(s.cueDef)}: {
         |\t\t\tcueDef:     ${q(s.cueDef)}
         |\t\t\tscalaClass: ${q(s.scalaClass)}$discLine
         |\t\t\tfields:     $fieldsStr
         |\t\t}""".stripMargin
    }

    val enumEntries = enums.sortBy(_._1).map { case (name, values) =>
      s"\t\t${q(name)}: [${values.map(q).mkString(", ")}]"
    }

    val unionEntries = unions.sortBy(_._1).map { case (name, values) =>
      s"\t\t$name: [${values.map(q).mkString(", ")}]"
    }

    s"""// SPDX-FileCopyrightText: 2026 Ledger SAS
       |//
       |// SPDX-License-Identifier: Apache-2.0
       |
       |// @generated: L1 config struct, union, and enum facts extracted from compiled Scala descriptors.
       |// @ref: @/polaris/generator/ConfigSchemaExportSpec.scala
       |// @ref: $$> $regenCommand
       |package checks
       |
       |configSchemaCatalog: {
       |\tstructs: {
       |${structEntries.mkString("\n")}
       |\t}
       |\tenums: {
       |${enumEntries.mkString("\n")}
       |\t}
       |\tunions: {
       |${unionEntries.mkString("\n")}
       |\t}
       |}
       |""".stripMargin

  private def exportCheckedIn(): Json =
    val out =
      Process(
        Seq("cue", "export", s"./$configPkgDir", "-e", "configSchemaCatalog", "--out", "json"),
        repoRoot.toFile
      ).!!
    parseJson(out).getOrElse(throw new IllegalStateException(s"cue export produced invalid JSON: $out"))

  test("exporter covers every remote and strategy subtype") {
    val stores = extractedStructs
      .filter(_.scalaClass.startsWith("StoreStrategyDesc."))
      .map(_.scalaClass.stripPrefix("StoreStrategyDesc."))
      .toSet
    assertEquals(stores, sealedSubtypeNames[StoreStrategyDesc].toSet)
    val coveredRemoteValues = extractedStructs
      .filter(_.scalaClass.startsWith("RemoteDesc."))
      .map(_.scalaClass.stripPrefix("RemoteDesc."))
      .toSet
    assertEquals(coveredRemoteValues, scalaRemoteValueSubtypes.toSet)

    val coveredBackpressure = extractedStructs
      .filter(_.scalaClass.startsWith("BackpressureStrategyDesc."))
      .map(_.scalaClass.stripPrefix("BackpressureStrategyDesc."))
      .toSet
    assertEquals(coveredBackpressure, scalaBackpressureSubtypes.toSet)

    val coveredLoadBalancer = extractedStructs
      .filter(_.scalaClass.startsWith("LoadBalancerStrategyDesc."))
      .map(_.scalaClass.stripPrefix("LoadBalancerStrategyDesc."))
      .toSet
    assertEquals(coveredLoadBalancer, scalaLoadBalancerSubtypes.toSet)
  }

  test("schema.gen.cue matches compiled Scala config descriptors and passes CUE rules") {
    val structs = extractedStructs
    val enums   = extractedEnums
    val unions  = extractedUnions

    if sys.props.contains("lobster.kb.regen") || sys.env.contains("LOBSTER_KB_REGEN") then
      IO.blocking {
        Files.writeString(repoRoot.resolve(configExportPath), renderConfigSchemaCue(structs, enums, unions))
        val _       = Process(Seq("cue", "fmt", configExportPath), repoRoot.toFile).!!
        val vetExit = Process(Seq("cue", "vet", s"./$configPkgDir", "-c"), repoRoot.toFile).!
        assertEquals(vetExit, 0, s"cue vet ./$configPkgDir -c failed after regeneration")
      }
    else
      IO.blocking {
        assertEquals(
          catalogToJson(structs, enums, unions),
          exportCheckedIn(),
          s"$configExportPath is stale -- regenerate with: $regenCommand"
        )
        val vetExit = Process(Seq("cue", "vet", s"./$configPkgDir", "-c"), repoRoot.toFile).!
        assertEquals(vetExit, 0, s"cue vet ./$configPkgDir -c failed")
      }
  }
