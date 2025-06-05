ThisBuild / scalaVersion     := "3.6.4"
ThisBuild / githubOwner      := "LedgerHQ"
ThisBuild / githubRepository := "lobster"
ThisBuild / versionScheme    := Some("semver-spec")
ThisBuild / organization     := "co.ledger"
ThisBuild / version          := sys.env.getOrElse("VERSION", "HEAD")

//turn warnings into errors
lazy val scalacFromEnv =
  Option(System.getenv("GITHUB_ACTIONS")).map(_ => "-Werror").toSeq ++ Seq(
    "-feature",
    "-Wunused:all",
    "-deprecation",
    "-Xmax-inlines:128"
  )
ThisBuild / scalacOptions ++= scalacFromEnv

val http4sVersion   = "0.23.30"
val circeVersion    = "0.14.10"
val munitVersion    = "1.1.0"
val circuitVersion  = "0.5.1"
val fs2Version      = "3.11.0"
val log4catsVersion = "2.7.0"
val pillarsVersion  = "0.5.0"
val lsx4sVersion    = "1.0.0"

projectDependencies ++= List(
  "org.http4s"        %% "http4s-core"         % http4sVersion,
  "org.http4s"        %% "http4s-client"       % http4sVersion,
  "org.http4s"        %% "http4s-server"       % http4sVersion,
  "org.http4s"        %% "http4s-dsl"          % http4sVersion,
  "io.chrisdavenport" %% "circuit"             % circuitVersion,
  "org.http4s"        %% "http4s-ember-client" % http4sVersion,
  "org.http4s"        %% "http4s-ember-server" % http4sVersion,
  "io.circe"          %% "circe-generic"       % circeVersion,
  "io.circe"          %% "circe-literal"       % circeVersion,
  "io.circe"          %% "circe-parser"        % circeVersion % Test,
  "org.http4s"        %% "http4s-circe"        % http4sVersion,
  "org.scalameta"     %% "munit"               % munitVersion % Test,
  "org.typelevel"     %% "munit-cats-effect"   % "2.0.0"      % Test,
  "org.typelevel"     %% "log4cats-core"       % log4catsVersion,
  "org.typelevel"     %% "log4cats-slf4j"      % log4catsVersion,
  "co.fs2"            %% "fs2-core"            % fs2Version,
  "co.fs2"            %% "fs2-io"              % fs2Version,
  "org.slf4j"          % "slf4j-simple"        % "2.0.17",
  "io.funktional"     %% "pillars-core"        % pillarsVersion,
  "io.funktional"     %% "pillars-http-client" % pillarsVersion,
  "org.gnieh"         %% "fs2-data-json-circe" % "1.11.2"
  //"co.ledger"         %% "lsx4s-core"          % lsx4sVersion,
  //"co.ledger"         %% "lsx4s-http"          % lsx4sVersion,
  //"co.ledger"         %% "lsx4s-http4s"        % lsx4sVersion
)

lazy val root = (project in file("."))
  .enablePlugins(BuildInfoPlugin)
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
      case x =>
        val oldStrategy = (ThisBuild / assemblyMergeStrategy).value
        oldStrategy(x)
    },
    buildInfoKeys    := Seq[BuildInfoKey](name, description, version),
    buildInfoOptions := Seq(BuildInfoOption.Traits("pillars.BuildInfo")),
    buildInfoPackage := "lobster.pillars",
    Test / parallelExecution := false, // several tests are using the same port, we may move them in IntegrationTest later and reenable parallel tests
    Test / fork    := true,
    Test / envVars := Map("RELEASE_NAME" -> name.value)
  )
