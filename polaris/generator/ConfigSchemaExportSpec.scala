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
import scala.sys.process.*

// @what: Extracts L1 config descriptor and enum facts from compiled Scala types, verifies exact
//        field & optionality parity against polaris/kb/config/*.cue, and regenerates schema.gen.cue.
// @ref: @/polaris/kb/config/schema.cue
// @ref: @/polaris/kb/config/schema.gen.cue
// @ref: @/polaris/kb/config/config.rules.cue
final class ConfigSchemaExportSpec extends CatsEffectSuite:

  private val repoRoot: Path =
    LazyList
      .iterate(Paths.get("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .find(path => Files.exists(path.resolve("build.sbt")))
      .getOrElse(throw new IllegalStateException("could not locate repo root (no build.sbt found upward)"))

  private val configPkgDir     = "polaris/kb/config"
  private val configExportPath = s"$configPkgDir/schema.gen.cue"
  private val regenCommand     = "mise run docs:gen"

  private case class ConfigFieldFact(name: String, scalaType: String, required: Boolean)
  private case class ConfigStructFact(
      cueDef: String,
      scalaClass: String,
      discriminator: Option[String],
      fields: List[ConfigFieldFact]
  )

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
    if cls == RemoteDesc.Deny.getClass then Nil
    else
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
      ("#CacheBudget", classOf[CacheDesc], None),
      ("#UserAgent", classOf[UserAgentDesc], None),
      ("#WeightedRemote", classOf[WeightedRemote], None),
      ("#SwitchBranch", classOf[SwitchBranch], None),
      ("#QueryParamBranch", classOf[QueryParamBranch], None),
      ("#HttpEndpoint", classOf[RemoteDesc.HttpEndpoint], Some("HttpEndpoint")),
      ("#WsEndpoint", classOf[RemoteDesc.WsEndpoint], Some("WsEndpoint")),
      ("#LoadBalancer", classOf[RemoteDesc.LoadBalancer], Some("LoadBalancer")),
      ("#FallBack", classOf[RemoteDesc.FallBack], Some("FallBack")),
      ("#JrpcFailover", classOf[RemoteDesc.Failover], Some("JrpcFailover")),
      ("#Switch", classOf[RemoteDesc.Switch], Some("Switch")),
      ("#QueryParamSwitch", classOf[RemoteDesc.QueryParamSwitch], Some("QueryParamSwitch")),
      ("#Rewrite", classOf[RemoteDesc.Rewrite], Some("Rewrite")),
      ("#Instrumented", classOf[RemoteDesc.Instrumented], Some("Instrumented")),
      ("#Cache", classOf[RemoteDesc.Cache], Some("Cache")),
      ("#Coalesce", classOf[RemoteDesc.Coalesce], Some("Coalesce")),
      ("#Backpressure", classOf[RemoteDesc.Backpressure], Some("Backpressure")),
      ("#Deny", RemoteDesc.Deny.getClass, Some("Deny")),
      ("#MethodFilter", classOf[RemoteDesc.MethodFilter], Some("MethodFilter")),
      ("#RefreshConfig", classOf[RefreshConfig], None),
      ("#TokenBucket", classOf[BackpressureStrategyDesc.TokenBucket], Some("TokenBucket"))
    )

    specs.map { case (cueDef, cls, disc) =>
      val simpleName = cls.getName
        .stripPrefix("lobster.desc.")
        .replace('$', '.')
        .stripSuffix(".")
      ConfigStructFact(
        cueDef = cueDef,
        scalaClass = simpleName,
        discriminator = disc,
        fields = extractFields(cls)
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

  // Parses `cue def ./polaris/kb/config` into:
  //   - struct fields: Map[#DefName -> Map[fieldName -> isOptional]] (excluding `type` discriminator and `_` hidden fields)
  //   - enum values:   Map[#DefName -> Set[stringLiteral]]
  private def parseCueDefinitions(cueDefOutput: String): (Map[String, Map[String, Boolean]], Map[String, Set[String]]) =
    val multiLineStart  = """^(#[A-Za-z0-9]+):\s*\{$""".r
    val singleLineField = """^(#[A-Za-z0-9]+):\s+([a-zA-Z0-9_]+)(\?)?:\s*(.+)$""".r
    val enumLine        = """^(#[A-Za-z0-9]+):\s*("[^"]*"(?:\s*\|\s*"[^"]*")*)$""".r
    val topLevelField   = """^\t([a-zA-Z0-9_]+)(\?)?:\s*(.+)$""".r
    val quotedLiteral   = """"([^"]*)"""".r

    val structs = scala.collection.mutable.Map.empty[String, Map[String, Boolean]]
    val enums   = scala.collection.mutable.Map.empty[String, Set[String]]

    var currentStruct: Option[String]                                = None
    var currentFields: scala.collection.mutable.Map[String, Boolean] = scala.collection.mutable.Map.empty
    var braceDepth                                                   = 0

    for line <- cueDefOutput.linesIterator do
      currentStruct match
        case Some(name) =>
          if braceDepth == 1 then
            line match
              case topLevelField(fieldName, opt, rhs) if !fieldName.startsWith("_") && fieldName != "type" =>
                val isOptional = opt != null || rhs.contains("| *")
                currentFields += (fieldName -> isOptional)
              case _ => ()
          braceDepth += line.count(_ == '{') - line.count(_ == '}')
          if braceDepth == 0 then
            structs += (name -> currentFields.toMap)
            currentStruct = None
            currentFields = scala.collection.mutable.Map.empty
        case None =>
          line match
            case multiLineStart(name) =>
              currentStruct = Some(name)
              currentFields = scala.collection.mutable.Map.empty
              braceDepth = 1
            case enumLine(name, literals) =>
              enums += (name -> quotedLiteral.findAllMatchIn(literals).map(_.group(1)).toSet)
            case singleLineField(name, fieldName, opt, rhs) if !fieldName.startsWith("_") =>
              if fieldName == "type" then structs += (name -> Map.empty)
              else
                val isOptional = opt != null || rhs.contains("| *")
                structs += (name -> Map(fieldName -> isOptional))
            case _ => ()

    (structs.toMap, enums.toMap)

  private def q(value: String): String =
    "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\""

  private def catalogToJson(
      structs: List[ConfigStructFact],
      enums: List[(String, List[String])]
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
      }*)
    )

  private def renderConfigSchemaCue(
      structs: List[ConfigStructFact],
      enums: List[(String, List[String])]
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

    s"""// SPDX-FileCopyrightText: 2026 Ledger SAS
       |//
       |// SPDX-License-Identifier: Apache-2.0
       |
       |// @generated: L1 config struct and enum facts extracted from compiled Scala descriptors.
       |// @ref: @/polaris/generator/ConfigSchemaExportSpec.scala
       |// @ref: $$> $regenCommand
       |package config
       |
       |configSchemaCatalog: {
       |\tstructs: {
       |${structEntries.mkString("\n")}
       |\t}
       |\tenums: {
       |${enumEntries.mkString("\n")}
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

  test("polaris/kb/config/*.cue definitions match compiled Scala config structs and enums") {
    IO.blocking {
      val cueDefOut              = Process(Seq("cue", "def", s"./$configPkgDir"), repoRoot.toFile).!!
      val (cueStructs, cueEnums) = parseCueDefinitions(cueDefOut)

      for s <- extractedStructs do
        val cueFields = cueStructs.getOrElse(
          s.cueDef,
          fail(s"Missing CUE definition ${s.cueDef} in $configPkgDir for Scala class ${s.scalaClass}")
        )
        val scalaFields = s.fields.map(f => f.name -> !f.required).toMap
        assertEquals(
          cueFields.keySet,
          scalaFields.keySet,
          s"Field mismatch between CUE ${s.cueDef} and Scala ${s.scalaClass}"
        )
        for (fieldName, scalaOptional) <- scalaFields do
          assertEquals(
            cueFields(fieldName),
            scalaOptional,
            s"Optionality mismatch on ${s.cueDef}.$fieldName (Scala optional=$scalaOptional, CUE optional=${cueFields(fieldName)})"
          )

      for (enumDef, scalaValues) <- extractedEnums do
        val cueValues = cueEnums.getOrElse(
          enumDef,
          fail(s"Missing CUE enum $enumDef in $configPkgDir")
        )
        assertEquals(
          cueValues,
          scalaValues.toSet,
          s"Enum values mismatch for $enumDef"
        )
    }
  }

  test("schema.gen.cue matches compiled Scala config descriptors and passes cue vet") {
    val structs = extractedStructs
    val enums   = extractedEnums

    if sys.props.contains("lobster.kb.regen") || sys.env.contains("LOBSTER_KB_REGEN") then
      IO.blocking {
        Files.writeString(repoRoot.resolve(configExportPath), renderConfigSchemaCue(structs, enums))
        val _ = Process(Seq("cue", "fmt", configExportPath), repoRoot.toFile).!!
      }
    else
      IO.blocking {
        assertEquals(
          catalogToJson(structs, enums),
          exportCheckedIn(),
          s"$configExportPath is stale -- regenerate with: $regenCommand"
        )
        val vetExit = Process(Seq("cue", "vet", s"./$configPkgDir", "-c"), repoRoot.toFile).!
        assertEquals(vetExit, 0, s"cue vet ./$configPkgDir -c failed")
      }
  }
