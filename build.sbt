
ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "3.3.3"

//turn warnings into errors
lazy val scalacFromEnv =
  Option(System.getenv("GITHUB_ACTIONS")).map(_ => "-Werror").toSeq ++ Seq(
    "-Wunused:all",
    "-deprecation",
    "-Xmax-inlines:128"
  )
ThisBuild / scalacOptions ++= scalacFromEnv


val http4sVersion  = "0.23.28"
val circeVersion   = "0.14.8"
val munitVersion   = "1.0.2"
val circuitVersion = "0.5.1"

projectDependencies ++= List(
  "org.http4s"                   %% "http4s-core"         % http4sVersion,
  "org.http4s"                   %% "http4s-client"       % http4sVersion,
  "org.http4s"                   %% "http4s-server"       % http4sVersion,
  "org.http4s"                   %% "http4s-dsl"          % http4sVersion,
  "io.chrisdavenport"            %% "circuit"             % circuitVersion,
  "io.circe"          %% "circe-generic"       % circeVersion,
  "io.circe"          %% "circe-literal"       % circeVersion,
  "io.circe"          %% "circe-parser"       % circeVersion % Test,
  "org.http4s"        %% "http4s-circe" % http4sVersion,
  "com.lihaoyi"                  %% "fastparse"           % "3.1.1",
  "com.softwaremill.magnolia1_3" %% "magnolia"            % "1.3.7",
  "org.scalameta"                %% "munit"               % munitVersion  % Test,
  "org.http4s"                   %% "http4s-ember-client" % http4sVersion % Test,
  "org.http4s"                   %% "http4s-ember-server" % http4sVersion % Test,
  "org.typelevel"                %% "munit-cats-effect"   % "2.0.0"       % Test,
)

lazy val root = (project in file("."))
  .settings(
    name                   := "lobster",
    assembly / assemblyOutputPath := file("target/lobster-uber.jar"),
  )
