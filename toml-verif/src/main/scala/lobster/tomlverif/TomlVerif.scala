// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.tomlverif

import cats.effect.ExitCode
import cats.effect.IO
import cats.effect.IOApp
import cats.syntax.all.*
import fs2.io.file.Files
import fs2.io.file.Path
import lobster.RequestID
import lobster.config.ConfigError
import lobster.config.parse
import lobster.desc.*
import scala.util.matching.Regex

object TomlVerif extends IOApp:

  private val envVarPattern: Regex = raw"\$$\{([A-Z0-9_]+)(?::-[^}]*)?\}".r

  private def placeholderEnv(content: String): Map[String, String] =
    envVarPattern.findAllMatchIn(content).map(_.group(1) -> "placeholder").toMap

  private def verifyFile(path: Path): IO[Boolean] =
    Files[IO]
      .readUtf8(path)
      .compile
      .string
      .flatMap { content =>
        val env = placeholderEnv(content)
        parse(content, env) match
          case Left(ConfigError.TomlParseError((keys, msg))) =>
            val location = if keys.isEmpty then "" else s" at ${keys.mkString(".")}"
            IO.println(s"[FAIL] $path — TOML parse error$location: $msg").as(false)
          case Left(ConfigError.MissingVariables(vars)) =>
            IO.println(s"[FAIL] $path — Missing variables: ${vars.mkString(", ")}").as(false)
          case Right(desc) =>
            printSummary(path, desc).as(true)
      }

  private def printSummary(path: Path, desc: LobsterDesc): IO[Unit] =
    val lines = scala.collection.mutable.ListBuffer.empty[String]

    def indent(depth: Int): String = "  " * depth

    def renderHealth(h: HealthCheckDesc, depth: Int): Unit = h match
      case HealthCheckDesc.AlwaysEnabled            => lines += s"${indent(depth)}health   : AlwaysEnabled"
      case HealthCheckDesc.AlwaysDisabled           => lines += s"${indent(depth)}health   : AlwaysDisabled"
      case HealthCheckDesc.Periodic(action, period) =>
        lines += s"${indent(depth)}health   : Periodic every $period"
        action match
          case HealthCheckActionDesc.CheckHttp(p)   => lines += s"${indent(depth + 1)}action : CheckHttp $p"
          case HealthCheckActionDesc.CheckJrpc(req) =>
            val reqId = req.id match
              case RequestID.Num(n) => n.toString
              case RequestID.Txt(s) => s""""$s""""
            lines += s"${indent(depth + 1)}action : CheckJrpc method=${req.method.value} id=$reqId"
          case HealthCheckActionDesc.CheckJrpcWs() =>
            lines += s"${indent(depth + 1)}action : CheckJrpcWs"

    def renderRemote(name: String, remote: RemoteDesc, depth: Int): Unit = remote match
      case RemoteDesc.Ref(ref) =>
        lines += s"${indent(depth)}$name -> Ref($ref)"
      case RemoteDesc.HttpEndpoint(n, uri, path, _, health, version, ignoreInvalidCert, timeout) =>
        lines += s"${indent(depth)}$name -> HttpEndpoint"
        lines += s"${indent(depth + 1)}name     : $n"
        lines += s"${indent(depth + 1)}uri      : $uri"
        if path.nonEmpty then lines += s"${indent(depth + 1)}path     : $path"
        lines += s"${indent(depth + 1)}version  : $version"
        if ignoreInvalidCert then lines += s"${indent(depth + 1)}ignoreInvalidCert: true"
        timeout.foreach(t => lines += s"${indent(depth + 1)}timeout  : $t")
        renderHealth(health, depth + 1)
      case RemoteDesc.WsEndpoint(n, uri, _, health, ignoreInvalidCert, timeout) =>
        lines += s"${indent(depth)}$name -> WsEndpoint"
        lines += s"${indent(depth + 1)}name     : $n"
        lines += s"${indent(depth + 1)}uri      : $uri"
        if ignoreInvalidCert then lines += s"${indent(depth + 1)}ignoreInvalidCert: true"
        timeout.foreach(t => lines += s"${indent(depth + 1)}timeout  : $t")
        renderHealth(health, depth + 1)
      case RemoteDesc.LoadBalancer(remotes) =>
        lines += s"${indent(depth)}$name -> LoadBalancer"
        remotes.zipWithIndex.foreach: (wr, i) =>
          lines += s"${indent(depth + 1)}[$i] weight=${wr.weight}"
          renderRemote("remote", wr.remote, depth + 2)
      case RemoteDesc.FallBack(primary, fallback) =>
        lines += s"${indent(depth)}$name -> FallBack"
        renderRemote("primary ", primary, depth + 1)
        renderRemote("fallback", fallback, depth + 1)
      case RemoteDesc.Failover(primary, fallback, mode, nonFailoverErrorCodes) =>
        val excluded =
          if nonFailoverErrorCodes.isEmpty then "" else s", nonFailover=${nonFailoverErrorCodes.mkString(",")}"
        lines += s"${indent(depth)}$name -> JrpcFailover (mode=$mode$excluded)"
        renderRemote("primary ", primary, depth + 1)
        renderRemote("fallback", fallback, depth + 1)
      case RemoteDesc.Switch(branches, default, healthMode, routing) =>
        lines += s"${indent(depth)}$name -> Switch (healthMode=$healthMode, routing=$routing)"
        branches.foreach(b => renderRemote(s"[${b.name.value}]", b.remote, depth + 1))
        renderRemote("default ", default, depth + 1)
      case RemoteDesc.QueryParamSwitch(key, branches, default, healthMode) =>
        lines += s"${indent(depth)}$name -> QueryParamSwitch (key=$key, healthMode=$healthMode)"
        branches.foreach(b => renderRemote(s"[$key=${b.value}]", b.remote, depth + 1))
        renderRemote("default ", default, depth + 1)
      case RemoteDesc.Rewrite(inner, mapping) =>
        lines += s"${indent(depth)}$name -> Rewrite (${mapping.size} rules)"
        renderRemote("inner   ", inner, depth + 1)
      case RemoteDesc.Instrumented(inner, n) =>
        lines += s"${indent(depth)}$name -> Instrumented($n)"
        renderRemote("inner   ", inner, depth + 1)
      case RemoteDesc.Cache(inner, ttl, n) =>
        lines += s"${indent(depth)}$name -> Cache($n, ttl=$ttl)"
        renderRemote("inner   ", inner, depth + 1)
      case RemoteDesc.Coalesce(inner, n) =>
        lines += s"${indent(depth)}$name -> Coalesce($n)"
        renderRemote("inner   ", inner, depth + 1)
      case RemoteDesc.Backpressure(inner, strategy, n) =>
        val descr = strategy match
          case BackpressureStrategyDesc.TokenBucket(capacity, refresh) =>
            val anchor = refresh.time.fold("")(t => s" @ $t ${refresh.zone}")
            s"TokenBucket(capacity=$capacity, every ${refresh.interval}$anchor)"
        lines += s"${indent(depth)}$name -> Backpressure($n) [$descr]"
        renderRemote("guarded ", inner, depth + 1)
      case RemoteDesc.Deny =>
        lines += s"${indent(depth)}$name -> Deny"
      case RemoteDesc.MethodFilter(inner, mode, methods) =>
        lines += s"${indent(depth)}$name -> MethodFilter (mode=$mode, patterns=${methods.mkString(", ")})"
        renderRemote("filtered", inner, depth + 1)

    lines += s"---------------------------------------------------------"
    lines += s"[OK] $path"
    lines += s"  endpoint : ${desc.host}:${desc.port}"
    lines += s"  admin    : ${desc.adminHost}:${desc.adminPort}"
    lines += s"  log      : ${desc.log}"
    lines += s"  telemetry: ${desc.telemetry}"

    val topology = desc.remote
    lines += s"  topology : Multi"
    lines += s"  backends:"
    topology.backends.foreach((name, remote) => renderRemote(name, remote, 2))
    lines += s"  frontends:"
    topology.frontends.foreach: (name, fd) =>
      val paths = List(fd.httpPath.map(p => s"http=$p"), fd.wsPath.map(p => s"ws=$p")).flatten.mkString(", ")
      lines += s"    $name -> $paths"
      renderRemote("remote", fd.remote, 3)

    lines.toList.traverse_(IO.println)

  private val depositDir: Path = Path("toml-verif/deposit")

  private def verifyAll: IO[ExitCode] =
    Files[IO]
      .list(depositDir)
      .filter(_.extName == ".toml")
      .evalMap(verifyFile)
      .compile
      .toList
      .flatMap: results =>
        val (ok, fail) = results.partition(identity)
        IO.println(s"\n${ok.size + fail.size} file(s) checked — ${ok.size} valid, ${fail.size} failed")
          .as(if fail.isEmpty then ExitCode.Success else ExitCode.Error)

  override def run(args: List[String]): IO[ExitCode] =
    args match
      case Nil =>
        verifyAll
      case filename :: Nil =>
        verifyFile(depositDir / filename).map(if _ then ExitCode.Success else ExitCode.Error)
      case _ =>
        IO.println("Usage: toml-verif [config.toml]").as(ExitCode.Error)
