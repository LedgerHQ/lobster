// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

import com.typesafe.sbt.packager.docker.ExecCmd

ThisBuild / scalaVersion  := "3.8.3"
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

val http4sVersion          = "0.23.33"
val circeVersion           = "0.14.15"
val munitVersion           = "1.2.4"
val fs2Version             = "3.13.0"
val otel4sVersion          = "0.17.0"
val scribeVersion          = "3.18.0"
val jacksonVersion         = "3.1.0"
val catsCoreVersion        = "2.13.0"
val catsEffectVersion      = "3.7.0"
val munitCatsEffectVersion = "2.2.0"
val tomlVersion            = "0.3.0"

lazy val jsonrpcScanner = (project in file("modules/jsonrpc-scanner"))
  .settings(
    name           := "lobster-jsonrpc-scanner",
    publish / skip := true,
    libraryDependencies ++= Seq(
      "tools.jackson.core" % "jackson-core"      % jacksonVersion,
      "org.typelevel"     %% "cats-core"         % catsCoreVersion,
      "co.fs2"            %% "fs2-core"          % fs2Version,
      "org.scalameta"     %% "munit"             % munitVersion           % Test,
      "org.typelevel"     %% "munit-cats-effect" % munitCatsEffectVersion % Test
    )
  )

lazy val root = (project in file("."))
  .enablePlugins(BuildInfoPlugin)
  .enablePlugins(JavaServerAppPackaging, DockerPlugin)
  .dependsOn(jsonrpcScanner)
  .settings(
    name                          := "lobster",
    description                   := "Lobster is a jrpc proxy",
    assembly / assemblyOutputPath := file("target/lobster-uber.jar"),
    // The module-info.class file is present in slf4j libraries.
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "maven", "org.webjars", "swagger-ui", "pom.properties") =>
        MergeStrategy.singleOrError
      case PathList("META-INF", "resources", "webjars", "swagger-ui", _*) =>
        MergeStrategy.singleOrError
      case PathList("module-info.class")                    => MergeStrategy.discard
      case x if x.endsWith("/module-info.class")            => MergeStrategy.discard
      case x if x.endsWith("/io.netty.versions.properties") => MergeStrategy.discard
      case PathList("io.netty.versions.properties")         => MergeStrategy.discard
      case x                                                =>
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
    Test / testOptions ++= (if (sys.env.contains("GITHUB_ACTIONS"))
                              Seq(Tests.Argument(new TestFramework("munit.Framework"), "--exclude-tags=loadtest"))
                            else Nil),
    dockerBaseImage                      := "ghcr.io/ledgerhq/debian-jdk:21",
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
    libraryDependencies ++= Seq(
      "org.http4s"        %% "http4s-core"         % http4sVersion,
      "org.http4s"        %% "http4s-client"       % http4sVersion,
      "org.http4s"        %% "http4s-server"       % http4sVersion,
      "org.http4s"        %% "http4s-dsl"          % http4sVersion,
      "org.http4s"        %% "http4s-ember-client" % http4sVersion,
      "org.http4s"        %% "http4s-ember-server" % http4sVersion,
      "io.circe"          %% "circe-generic"       % circeVersion,
      "io.circe"          %% "circe-literal"       % circeVersion,
      "io.circe"          %% "circe-parser"        % circeVersion           % Test,
      "org.http4s"        %% "http4s-circe"        % http4sVersion,
      "org.scalameta"     %% "munit"               % munitVersion           % Test,
      "org.typelevel"     %% "munit-cats-effect"   % munitCatsEffectVersion % Test,
      "org.typelevel"     %% "cats-effect"         % catsEffectVersion,
      "co.fs2"            %% "fs2-core"            % fs2Version,
      "co.fs2"            %% "fs2-io"              % fs2Version,
      "org.typelevel"     %% "otel4s-sdk"          % otel4sVersion,
      "org.typelevel"     %% "otel4s-sdk-exporter" % otel4sVersion,
      "com.outr"          %% "scribe"              % scribeVersion,
      "com.outr"          %% "scribe-slf4j2"       % scribeVersion,
      "com.outr"          %% "scribe-cats"         % scribeVersion,
      "com.outr"          %% "scribe-json-circe"   % scribeVersion,
      "com.indoorvivants" %% "toml"                % tomlVersion
    )
  )

lazy val pipeline = (project in file("modules/pipeline"))
  .dependsOn(root, jsonrpcScanner)
  .settings(
    name := "lobster-pipeline",
    libraryDependencies ++= Seq(
      "org.scalameta" %% "munit"             % munitVersion           % Test,
      "org.typelevel" %% "munit-cats-effect" % munitCatsEffectVersion % Test
    )
  )
