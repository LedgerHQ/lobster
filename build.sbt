// SPDX-FileCopyrightText: 2025 Ledger SAS
// SPDX-License-Identifier: Apache-2.0

import com.typesafe.sbt.packager.docker.ExecCmd
import scala.scalanative.build.*
import scala.sys.process.Process

ThisBuild / scalaVersion  := "3.9.0"
ThisBuild / versionScheme := Some("semver-spec")
ThisBuild / organization  := "co.ledger"

//turn warnings into errors
lazy val scalacFromEnv = Seq.concat(
  if (sys.env.contains("GITHUB_ACTIONS")) Some("-Werror") else None,
  Seq(
    "-feature",
    "-Wunused:all",
    "-deprecation",
    "-Xmax-inlines:128"
  )
)
ThisBuild / scalacOptions ++= scalacFromEnv

// License check ??? only permissive OSS licenses are allowed
ThisBuild / licenseCheckAllow := Seq(
  LicenseCategory.Apache,
  LicenseCategory.MIT,
  LicenseCategory.BSD,
  LicenseCategory.Mozilla,
  LicenseCategory.PublicDomain,
  LicenseCategory.CC0
)
ThisBuild / licenseCheckExclusions := { case DepModuleInfo("junit", "junit", _) =>
  true
}
// SBOM generation ??? produces a CycloneDX 1.6 BOM JSON in target/
// Run with: sbt makeBom
// CI regenerates it on every run and uploads it as a build artifact.

val http4sVersion          = "0.23.39"
val http4sJdkClientVersion = "0.10.0"
val circeVersion           = "0.14.17"
val munitVersion           = "1.3.6"
val fs2Version             = "3.16.0"
val otel4sVersion          = "0.19.5"
val scribeVersion          = "3.19.1"
val catsCoreVersion        = "2.13.0"
val catsEffectVersion      = "3.7.1"
val munitCatsEffectVersion = "2.2.1"
val tomlVersion            = "0.3.0"
val scalaJavaTimeVersion   = "2.11.0"

// Regenerate config/gen/<name>.toml from the typed CUE examples in config/.
// There is one `<name>.cue` per example, each holding a `examples.<name>`
// value type-checked against the #LobsterConfig schema in
// polaris/components/lobster. config/gen is generated (git-ignored); the CUE
// files are the single source of truth. Requires the `cue` CLI (via mise).
// @transient + Def.uncached: opt out of sbt 2.x caching (Seq[File] isn't a cacheable output; always regenerate).
@transient val generateConfigToml = taskKey[Seq[File]]("Generate config/gen/*.toml from the CUE examples in config/")

lazy val root = (project in file("."))
  .enablePlugins(BuildInfoPlugin)
  .enablePlugins(JavaServerAppPackaging, DockerPlugin)
  .settings(
    name               := "lobster",
    description        := "Lobster is a jrpc proxy",
    generateConfigToml := Def.uncached {
      val log    = streams.value.log
      val cueDir = (ThisBuild / baseDirectory).value / "config"
      val genDir = cueDir / "gen"
      val header = "# SPDX-FileCopyrightText: 2025 Ledger SAS\n#\n# SPDX-License-Identifier: Apache-2.0\n\n"

      def cue(args: String*): String = Process("cue" +: args, cueDir).!!

      cue("vet", ".") // type-check every example against the schema; throws on failure

      IO.delete(genDir)
      IO.createDirectory(genDir)

      // One file per example: the file name is the example key.
      val names = (cueDir * "*.cue").get().toList.map(_.getName.stripSuffix(".cue")).sorted

      val tomls = names.map { name =>
        val out = genDir / s"$name.toml"
        IO.write(out, header + cue("export", ".", "-e", s"""examples["$name"]""", "--out", "toml"))
        out
      }

      log.info(s"Generated ${tomls.size} config(s) into $genDir")
      tomls
    },
    // Tests read the generated configs from config/gen, so make them present
    // before test sources are compiled (and thus before any test runs).
    Test / compile                := Def.uncached((Test / compile).dependsOn(generateConfigToml).value),
    assembly / assemblyOutputPath := Def.uncached((ThisBuild / baseDirectory).value / "target" / "lobster-uber.jar"),
    Docker / com.typesafe.sbt.packager.universal.UniversalPlugin.autoImport.stagingDirectory := (ThisBuild / baseDirectory).value / "target" / "docker" / "stage",
    // The module-info.class file is present in slf4j libraries.
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "maven", "org.webjars", "swagger-ui", "pom.properties") =>
        MergeStrategy.singleOrError
      case PathList("META-INF", "resources", "webjars", "swagger-ui", _*) =>
        MergeStrategy.singleOrError
      case PathList("module-info.class")         => MergeStrategy.discard
      case x if x.endsWith("/module-info.class") => MergeStrategy.discard
      case x                                     =>
        val oldStrategy = (ThisBuild / assemblyMergeStrategy).value
        oldStrategy(x)
    },
    buildInfoKeys    := Seq[BuildInfoKey](name, version),
    buildInfoPackage := "lobster",
    Test / parallelExecution := true, // several tests are using the same port, we may move them in IntegrationTest later and reenable parallel tests
    Test / fork := true,
    Test / javaOptions ++= Seq(
      "-Xms512m",
      "-Xmx2g",
      "-XX:+AlwaysPreTouch",
      "-Xlog:gc*:file=target/gc.log:time,uptime,level,tags"
    ),
    Test / envVars := Map("RELEASE_NAME" -> name.value),
    Test / testOptions ++= (if (sys.env.contains("LOADTEST")) Nil
                            else Seq(Tests.Argument(new TestFramework("munit.Framework"), "--exclude-tags=loadtest"))),
    dockerBaseImage                      := "jfrog.ledgerlabs.net/infra-oci-prod-green/debian-jdk:21",
    Docker / daemonUserUid               := None,
    Docker / daemonUser                  := "ledger",
    Docker / daemonGroup                 := "ledger",
    Docker / defaultLinuxInstallLocation := "/app",
    dockerExposedPorts                   := Seq(8082),
    dockerCmd                            := Seq(s"/app/bin/lobster"),
    // Remove current value for entrypoint
    dockerCommands := dockerCommands.value.filterNot {
      case ExecCmd("ENTRYPOINT", _*) => true
      case _                         => false
    },
    Compile / unmanagedSourceDirectories += (ThisBuild / baseDirectory).value / "src" / "main" / "scala-jvm",
    libraryDependencies ++= Seq(
      "org.typelevel"                %% "cats-core"                  % catsCoreVersion,
      "org.http4s"                   %% "http4s-core"                % http4sVersion,
      "org.http4s"                   %% "http4s-client"              % http4sVersion,
      "org.http4s"                   %% "http4s-server"              % http4sVersion,
      "org.http4s"                   %% "http4s-dsl"                 % http4sVersion,
      "org.http4s"                   %% "http4s-ember-client"        % http4sVersion,
      "org.http4s"                   %% "http4s-ember-server"        % http4sVersion,
      "org.http4s"                   %% "http4s-jdk-http-client"     % http4sJdkClientVersion,
      "io.circe"                     %% "circe-generic"              % circeVersion,
      "io.circe"                     %% "circe-literal"              % circeVersion,
      "io.circe"                     %% "circe-parser"               % circeVersion,
      "org.http4s"                   %% "http4s-circe"               % http4sVersion,
      "org.scalameta"                %% "munit"                      % munitVersion           % Test,
      "org.typelevel"                %% "munit-cats-effect"          % munitCatsEffectVersion % Test,
      "org.typelevel"                %% "cats-effect"                % catsEffectVersion,
      "org.typelevel"                %% "cats-effect-testkit"        % catsEffectVersion      % Test,
      "co.fs2"                       %% "fs2-core"                   % fs2Version,
      "co.fs2"                       %% "fs2-io"                     % fs2Version,
      "org.typelevel"                %% "otel4s-sdk"                 % otel4sVersion,
      "org.typelevel"                %% "otel4s-sdk-exporter"        % otel4sVersion,
      "org.typelevel"                %% "otel4s-sdk-metrics-testkit" % otel4sVersion          % Test,
      "com.outr"                     %% "scribe"                     % scribeVersion,
      "com.outr"                     %% "scribe-slf4j2"              % scribeVersion,
      "com.outr"                     %% "scribe-cats"                % scribeVersion,
      "com.indoorvivants"            %% "toml"                       % tomlVersion
    )
  )

lazy val lobsterNative = (project in file("native"))
  .enablePlugins(ScalaNativePlugin, BuildInfoPlugin)
  .settings(
    name                                 := "lobster",
    buildInfoKeys                        := Seq[BuildInfoKey](name, version),
    buildInfoPackage                     := "lobster",
    Compile / mainClass                  := Some("lobster.Lobster"),
    Compile / unmanagedSourceDirectories := Seq(
      (ThisBuild / baseDirectory).value / "src" / "main" / "scala",
      (ThisBuild / baseDirectory).value / "src" / "main" / "scala-native"
    ),
    nativeConfig ~= {
      _.withMode(Mode.releaseFast)
        .withGC(GC.immix)
        .withMultithreading(true)
    },
    libraryDependencies ++= Seq(
      "org.typelevel"     %% "cats-core"            % catsCoreVersion,
      "org.typelevel"     %% "cats-effect"          % catsEffectVersion,
      "co.fs2"            %% "fs2-core"             % fs2Version,
      "co.fs2"            %% "fs2-io"               % fs2Version,
      "org.http4s"        %% "http4s-core"          % http4sVersion,
      "org.http4s"        %% "http4s-client"        % http4sVersion,
      "org.http4s"        %% "http4s-server"        % http4sVersion,
      "org.http4s"        %% "http4s-dsl"           % http4sVersion,
      "org.http4s"        %% "http4s-ember-client"  % http4sVersion,
      "org.http4s"        %% "http4s-ember-server"  % http4sVersion,
      "org.http4s"        %% "http4s-circe"         % http4sVersion,
      "io.circe"          %% "circe-generic"        % circeVersion,
      "io.circe"          %% "circe-literal"        % circeVersion,
      "io.circe"          %% "circe-parser"         % circeVersion,
      "org.typelevel"     %% "otel4s-sdk"           % otel4sVersion,
      "org.typelevel"     %% "otel4s-sdk-exporter"  % otel4sVersion,
      "com.outr"          %% "scribe"               % scribeVersion,
      "com.outr"          %% "scribe-cats"          % scribeVersion,
      "com.indoorvivants" %% "toml"                 % tomlVersion,
      "io.github.cquiroz" %% "scala-java-time"      % scalaJavaTimeVersion,
      "io.github.cquiroz" %% "scala-java-time-tzdb" % scalaJavaTimeVersion
    )
  )

lazy val tomlVerif = (project in file("toml-verif"))
  .dependsOn(root)
  .settings(
    name                := "toml-verif",
    run / fork          := true,
    run / baseDirectory := (ThisBuild / baseDirectory).value
  )
