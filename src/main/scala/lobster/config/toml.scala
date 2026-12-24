// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package config

import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port
import io.circe.Json
import java.time.LocalTime
import java.time.ZoneId
import lobster.desc.*
import org.http4s.Uri
import scala.concurrent.duration.Duration
import scala.concurrent.duration.DurationInt
import scala.concurrent.duration.FiniteDuration
import scala.util.Try
import scala.util.matching.Regex
import scribe.Level
import toml.*
import toml.Value.*
import toml.derivation.DefaultParams
import toml.derivation.auto.op

extension [A](codec: Codec[A])

  def map[B](f: A => B): Codec[B] = Codec: (value, defaults, index) =>
    codec(value, defaults, index).map(f)

  def emap[B](f: A => Either[String, B]): Codec[B] = Codec: (value, defaults, index) =>
    codec(value, defaults, index).flatMap { a =>
      f(a).left.map(err => Nil -> s"Error at index $index: $err")
    }

  def emapTry[B](f: A => Try[B]): Codec[B] =
    emap(a => f(a).toEither.left.map(err => s"Error during decoding: $err"))

  def orElse(other: Codec[A]): Codec[A] = Codec: (value, defaults, index) =>
    codec(value, defaults, index) orElse other(value, defaults, index)

  def widen[B >: A]: Codec[B] = codec.map(identity)

extension (dummy: Codec.type)
  def constant[A](a: A): Codec[A] = Codec((_, _, _) => Right(a))

  def summon[A](using codec: Codec[A]): Codec[A] = codec

  def discriminated[A](discriminator: String)(cases: PartialFunction[String, Codec[A]]): Codec[A] =
    Codec: (value, _, _) =>
      value match
        case table: Tbl =>
          table.values.get(discriminator) match
            case Some(Str(value)) =>
              cases.lift(value) match
                case Some(codec) => codec(table.copy(values = table.values - discriminator), Map.empty, 0)
                case None        => Left(Nil -> s"Unknown discriminator value '$value' for field '$discriminator'")
            case _ => Left(Nil -> s"Missing discriminator field '$discriminator'")
        case _ => Left(Nil -> "Expected a table")

given Codec[RpcMethod] = Codec.stringCodec.map(RpcMethod.apply)

given Codec[WireRequest] = Codec: (value, _, index) =>
  value match
    case table: Tbl =>
      val id = table.values.get("id") match
        case Some(Num(n)) => Right(RequestID.Num(n.toInt))
        case Some(Str(s)) => Right(RequestID.Txt(s))
        case Some(_) => Left(Nil -> s"Invalid 'id' field for WireRequest at index $index, expected number or string")
        case None    => Left(Nil -> s"Missing 'id' field for WireRequest at index $index")

      val method = table.values.get("method") match
        case Some(Str(s)) => Right(RpcMethod(s))
        case Some(_)      => Left(Nil -> s"Invalid 'method' field for WireRequest at index $index, expected string")
        case None         => Left(Nil -> s"Missing 'method' field for WireRequest at index $index")

      val params: Either[Parse.Error, Option[Json]] = table.values.get("params") match
        case Some(_) => ???
        case None    => Right(None)

      (id, method, params).mapN(WireRequest(_, _, _))

    case _ => Left(Nil -> s"Expected a table for WireRequest at index $index")

given Codec[HealthCheckActionDesc.CheckHttp]   = Codec.derived
given Codec[HealthCheckActionDesc.CheckJrpc]   = Codec.derived
given Codec[HealthCheckActionDesc.CheckJrpcWs] = Codec.derived

given Codec[HealthCheckActionDesc] = Codec.discriminated("type"):
  case "CheckHttp"   => Codec.summon[HealthCheckActionDesc.CheckHttp].widen
  case "CheckJrpc"   => Codec.summon[HealthCheckActionDesc.CheckJrpc].widen
  case "CheckJrpcWs" => Codec.summon[HealthCheckActionDesc.CheckJrpcWs].widen

given Codec[FiniteDuration] =
  Codec.stringCodec.emap: str =>
    Try(Duration(str)).toEither.left
      .map(_.getMessage)
      .flatMap:
        case fd: FiniteDuration => Right(fd)
        case _                  => Left(s"Expected finite duration, got '$str'")

given Codec[LocalTime] = Codec.stringCodec.emapTry(str => Try(LocalTime.parse(str)))
given Codec[ZoneId]    = Codec.stringCodec.emapTry(str => Try(ZoneId.of(str)))

given Codec[HealthCheckDesc.Periodic] = Codec.derived

given Codec[HealthCheckDesc] =
  Codec.discriminated("type"):
    case "AlwaysEnabled"  => Codec.constant(HealthCheckDesc.AlwaysEnabled)
    case "AlwaysDisabled" => Codec.constant(HealthCheckDesc.AlwaysDisabled)
    case "Periodic"       => Codec.summon[HealthCheckDesc.Periodic].widen

given Codec[WeightedRemote]   = Codec.derived
given Codec[SwitchBranch]     = Codec.derived
given Codec[QueryParamBranch] = Codec.derived
given Codec[ParamBranch]      = Codec.derived

given Codec[Version] =
  Codec.stringCodec.emap:
    case "V1" => Right(Version.V1)
    case "V2" => Right(Version.V2)
    case _    => Left("Expected 'V1' or 'V2' for Version")

given Codec[SwitchHealthMode] =
  Codec.stringCodec.emap:
    case "AnyHealthy"    => Right(SwitchHealthMode.AnyHealthy)
    case "AllHealthy"    => Right(SwitchHealthMode.AllHealthy)
    case "AlwaysEnabled" => Right(SwitchHealthMode.AlwaysEnabled)
    case str => Left(s"Expected 'AnyHealthy', 'AllHealthy' or 'AlwaysEnabled' for SwitchHealthMode, got: $str")

given Codec[RoutingMode] =
  Codec.stringCodec.emap:
    case "Exact"  => Right(RoutingMode.Exact)
    case "Regexp" => Right(RoutingMode.Regexp)
    case str      => Left(s"Expected 'Exact' or 'Regexp' for RoutingMode, got: $str")

given Codec[Map[RpcMethod, RpcMethod]] =
  Codec.summon[Map[String, String]].map(_.map((k, v) => RpcMethod(k) -> RpcMethod(v)))

private def namedCodec[A](label: String, values: Array[A])(name: A => String): Codec[A] =
  Codec.stringCodec.emap: str =>
    values
      .find(name(_) == str)
      .toRight(s"Expected ${values.map(v => s"'${name(v)}'").mkString(", ")} for $label, got: $str")

given Codec[CacheDriver]    = namedCodec("cache driver", CacheDriver.values)(_.name)
given Codec[CacheEmptyMode] = namedCodec("cache policy empty", CacheEmptyMode.values)(_.name)
given Codec[CacheAppliesTo] = namedCodec("cache policy appliesTo", CacheAppliesTo.values)(_.name)
given Codec[ByteSize]       = Codec.stringCodec.emap(ByteSize.parse)
given Codec[RegexPattern]   = Codec.stringCodec.emap(RegexPattern.parse)

given Codec[ParamPattern] =
  def decode(value: Value): Either[String, ParamPattern] = value match
    case Str(text)   => RegexPattern.parse(text).map(ParamPattern.Text(_))
    case Num(number) => Right(ParamPattern.Literal(number.toString))
    case Real(value) => Right(ParamPattern.Literal(value.toString))
    case Bool(value) => Right(ParamPattern.Literal(value.toString))
    case Arr(items)  => items.traverse(decode).map(ParamPattern.Arr(_))
    case Tbl(fields) => fields.toList.traverse((k, v) => decode(v).map(k -> _)).map(kvs => ParamPattern.Obj(kvs.toMap))
    case other       => Left(s"Unsupported value in cache policy params: $other")
  Codec((value, _, _) => decode(value).left.map(Nil -> _))

given Codec[MemoryConnectorDesc] = Codec.derived
given Codec[PostgresUri]         = Codec.stringCodec.emap(PostgresUri.parse)

// The table name goes into SQL text, and leaves room for the suffix of the index name (63 characters at most).
private val postgresTable = "[A-Za-z_][A-Za-z0-9_]{0,47}".r

given Codec[PostgresqlConnectorDesc] =
  Codec
    .derived[PostgresqlConnectorDesc]
    .emap: pg =>
      if !postgresTable.matches(pg.table) then Left(s"Invalid postgresql table '${pg.table}'")
      else if pg.maxConns < 1 || pg.minConns < 0 then Left("postgresql needs maxConns >= 1 and minConns >= 0")
      else Right(pg)

given Codec[CacheConnectorDesc] =
  Codec
    .derived[CacheConnectorDesc]
    .emap: connector =>
      if connector.driver == CacheDriver.Postgresql && connector.postgresql.isEmpty then
        Left(s"Cache connector '${connector.connectorId}' needs a 'postgresql' table")
      else Right(connector)

given Codec[CachePolicyDesc] = Codec.derived
given Codec[CacheDesc]       =
  Codec
    .derived[CacheDesc]
    .emap: cache =>
      val ids        = cache.connectors.map(_.connectorId)
      val duplicates = ids.diff(ids.distinct).distinct
      val unknown    = cache.policies.map(_.connector).distinct.diff(ids)
      if duplicates.nonEmpty then
        Left(s"Cache connector ids must be unique, found duplicates: ${duplicates.mkString(", ")}")
      else if unknown.nonEmpty then Left(s"Cache policies use unknown connectors: ${unknown.mkString(", ")}")
      else if cache.network.isEmpty && cache.connectors.exists(_.driver == CacheDriver.Postgresql) then
        Left("cache.network is required with a postgresql connector, for example \"evm:1\"")
      else Right(cache)

given Codec[RemoteDesc.Ref]          = Codec.derived
given Codec[RemoteDesc.HttpEndpoint] =
  Codec
    .derived[RemoteDesc.HttpEndpoint]
    .emap: endpoint =>
      if endpoint.retries >= 0 then Right(endpoint)
      else Left(s"retries must be non-negative, got ${endpoint.retries}")
given Codec[RemoteDesc.WsEndpoint] = Codec.derived
private case class PeakEwmaStrategyConfig(
    decay: FiniteDuration = 10.seconds,
    nonErrorHttpStatusCodes: List[Int] = Nil,
    jrpcErrorCodes: List[Int] = Nil
)

private given Codec[PeakEwmaStrategyConfig] =
  Codec
    .derived[PeakEwmaStrategyConfig]
    .emap: cfg =>
      if cfg.decay > Duration.Zero then Right(cfg)
      else Left(s"decay must be strictly positive, got ${cfg.decay}")

private def loadBalancerCodec(using Codec[RemoteDesc]): Codec[RemoteDesc.LoadBalancer] = Codec: (value, _, index) =>
  value match
    case table: Tbl =>
      val remotesValue =
        table.values.get("remotes").toRight(Nil -> s"Missing 'remotes' field for LoadBalancer at index $index")

      def decodeWeighted: Either[Parse.Error, RemoteDesc.LoadBalancer] =
        remotesValue.flatMap: rv =>
          Codec
            .summon[List[WeightedRemote]]
            .apply(rv, Map.empty, index)
            .flatMap: remotes =>
              if remotes.forall(_.weight > 0) then
                Right(RemoteDesc.LoadBalancer(LoadBalancerStrategyDesc.WeightedRoundRobin(remotes)))
              else Left(Nil -> s"WeightedRoundRobin requires strictly positive weights at index $index")

      table.values.get("strategy") match
        case None =>
          Left(Nil -> s"Missing 'strategy' field for LoadBalancer at index $index")
        case Some(stratTbl: Tbl) =>
          stratTbl.values.get("type") match
            case Some(Str("WeightedRoundRobin")) => decodeWeighted
            case Some(Str("PeakEwma"))           =>
              for
                rv <- remotesValue
                _  <- rv match
                  case Arr(items) if items.exists { case Tbl(m) => m.contains("weight"); case _ => false } =>
                    Left(Nil -> s"PeakEwma does not support 'weight' on remotes at index $index")
                  case _ =>
                    Right(())
                remotes <- Codec.summon[List[RemoteDesc]].apply(rv, Map.empty, index)
                cfg     <- Codec
                  .summon[PeakEwmaStrategyConfig]
                  .apply(stratTbl.copy(values = stratTbl.values - "type"), Map.empty, index)
              yield RemoteDesc.LoadBalancer(
                LoadBalancerStrategyDesc.PeakEwma(remotes, cfg.decay, cfg.nonErrorHttpStatusCodes, cfg.jrpcErrorCodes)
              )
            case Some(Str(other)) =>
              Left(Nil -> s"Unknown LoadBalancer strategy '$other' at index $index")
            case _ =>
              Left(Nil -> s"Missing 'type' field in LoadBalancer strategy at index $index")
        case Some(_) =>
          Left(Nil -> s"Expected a table for LoadBalancer 'strategy' at index $index")

    case _ => Left(Nil -> s"Expected a table for LoadBalancer at index $index")
given Codec[RemoteDesc.FallBack] = Codec.derived
given Codec[FailoverHealthMode]  =
  Codec.stringCodec.emap:
    case "All" => Right(FailoverHealthMode.All)
    case "Any" => Right(FailoverHealthMode.Any)
    case str   => Left(s"Expected 'All' or 'Any' for FailoverHealthMode, got: $str")

given Codec[RemoteDesc.Failover] = Codec.derived
given Codec[RemoteDesc.Switch]   = Codec.derived

given Codec[MethodFilterMode] =
  Codec.stringCodec.emap:
    case "Allow" => Right(MethodFilterMode.Allow)
    case "Deny"  => Right(MethodFilterMode.Deny)
    case str     => Left(s"Expected 'Allow' or 'Deny' for MethodFilter mode, got: $str")

given Codec[RemoteDesc.MethodFilter] =
  Codec
    .derived[RemoteDesc.MethodFilter]
    .emap: filter =>
      filter.methods
        .collectFirst { case pattern if Try(pattern.r).isFailure => s"Invalid MethodFilter pattern: $pattern" }
        .toLeft(filter)
given Codec[RemoteDesc.QueryParamSwitch] = Codec.derived
given Codec[RemoteDesc.ParamSwitch]      =
  Codec
    .derived[RemoteDesc.ParamSwitch]
    .emap: ps =>
      lobster.remotes.ParamSwitch.parsePath(ps.path).as(ps)
given Codec[RemoteDesc.Rewrite]      = Codec.derived
given Codec[RemoteDesc.Instrumented] = Codec.derived
given Codec[RemoteDesc.Cache]        = Codec.derived

given Codec[RefreshConfig] =
  val derived = Codec.derived[RefreshConfig]
  derived.emap: refresh =>
    if refresh.interval <= 1.day then Right(refresh)
    else Left(s"refresh interval must be <= 1 day, got ${refresh.interval}")

given Codec[BackpressureStrategyDesc.TokenBucket] = Codec.derived
given Codec[BackpressureStrategyDesc]             =
  Codec.discriminated("type"):
    case "TokenBucket" => Codec.summon[BackpressureStrategyDesc.TokenBucket].widen

given Codec[RemoteDesc.Backpressure]     = Codec.derived
given Codec[RemoteDesc.OutlierDetection] =
  Codec
    .derived[RemoteDesc.OutlierDetection]
    .emap: od =>
      if od.consecutiveFailures <= 0 then
        Left(s"consecutiveFailures must be strictly positive, got ${od.consecutiveFailures}")
      else if od.baseEjectionTime <= Duration.Zero then
        Left(s"baseEjectionTime must be strictly positive, got ${od.baseEjectionTime}")
      else if od.maxEjectionTime <= Duration.Zero then
        Left(s"maxEjectionTime must be strictly positive, got ${od.maxEjectionTime}")
      else Right(od)

given remoteDescCodec: Codec[RemoteDesc] =
  val discriminated = Codec.discriminated("type"):
    case "Ref"              => Codec.summon[RemoteDesc.Ref].widen
    case "HttpEndpoint"     => Codec.summon[RemoteDesc.HttpEndpoint].widen
    case "WsEndpoint"       => Codec.summon[RemoteDesc.WsEndpoint].widen
    case "LoadBalancer"     => loadBalancerCodec(using remoteDescCodec).widen
    case "FallBack"         => Codec.summon[RemoteDesc.FallBack].widen
    case "JrpcFailover"     => Codec.summon[RemoteDesc.Failover].widen
    case "Switch"           => Codec.summon[RemoteDesc.Switch].widen
    case "QueryParamSwitch" => Codec.summon[RemoteDesc.QueryParamSwitch].widen
    case "ParamSwitch"      => Codec.summon[RemoteDesc.ParamSwitch].widen
    case "Rewrite"          => Codec.summon[RemoteDesc.Rewrite].widen
    case "Instrumented"     => Codec.summon[RemoteDesc.Instrumented].widen
    case "Cache"            => Codec.summon[RemoteDesc.Cache].widen
    case "Backpressure"     => Codec.summon[RemoteDesc.Backpressure].widen
    case "OutlierDetection" => Codec.summon[RemoteDesc.OutlierDetection].widen
    case "Deny"             => Codec.constant(RemoteDesc.Deny)
    case "MethodFilter"     => Codec.summon[RemoteDesc.MethodFilter].widen

  val shortRef = Codec.stringCodec.map: str =>
    RemoteDesc.Ref(str)

  shortRef.widen `orElse` discriminated

given Codec[FrontendRpcErrorLogDesc] = Codec.derived
given Codec[FrontendDesc]            = Codec.derived
given Codec[TopologyDesc]            =
  Codec
    .derived[TopologyDesc]
    .emap: topology =>
      topology.duplicateCacheNames match
        case Nil   => Right(topology)
        case names => Left(s"Cache names must be unique, found duplicates: ${names.mkString(", ")}")

given Codec[Host] =
  Codec.stringCodec.emap: str =>
    Host.fromString(str) match
      case Some(host) => Right(host)
      case None       => Left(s"Invalid host: $str")

given Codec[Port] =
  val portFromInt = Codec.intCodec.emap: port =>
    Port.fromInt(port).toRight(s"Port number out of range: $port")

  val portFromString = Codec.stringCodec.emap: port =>
    Port.fromString(port).toRight(s"Invalid port: $port")

  portFromInt `orElse` portFromString

given Codec[Uri.Path] =
  Codec.stringCodec.emapTry(input => Try(Uri.Path.unsafeFromString(input)))

given Codec[Level] =
  Codec.stringCodec.emap: str =>
    Level.get(str).toRight(s"Invalid log level: $str")

given Codec[Telemetry.Enabled] =
  Codec.stringCodec.emap:
    case "Yes"      => Right(Telemetry.Enabled.Yes)
    case "No"       => Right(Telemetry.Enabled.No)
    case "LoadTest" => Right(Telemetry.Enabled.LoadTest)
    case str        => Left(s"Expected 'Yes', 'No', or 'LoadTest' for Telemetry.Enabled, got: $str")

given Codec[ParserMode] =
  Codec.stringCodec.emap {
    case "Strict"  => Right(ParserMode.Strict)
    case "Lenient" => Right(ParserMode.Lenient)
    case str       => Left(s"Expected 'Strict' or 'Lenient' for ParsingRequest, got: $str")
  }

private val userAgentName = "[a-z0-9][a-z0-9._-]*".r

given Codec[UserAgentDesc] =
  Codec
    .derived[UserAgentDesc]
    .emap: client =>
      if !userAgentName.matches(client.name) then
        Left(s"Invalid userAgents name '${client.name}': use lowercase letters, digits, '.', '_' or '-'")
      else if Set("unknown", "other").contains(client.name) then
        Left(s"Invalid userAgents name '${client.name}': it is reserved")
      else if Try(client.pattern.r).isFailure then Left(s"Invalid userAgents pattern: ${client.pattern}")
      else Right(client)

given Codec[SamplerDesc] =
  Codec
    .derived[SamplerDesc]
    .emap: desc =>
      if desc.salt.isEmpty then Left("sampler.salt must not be empty")
      else if desc.maxDuration <= Duration.Zero then
        Left(s"sampler.maxDuration must be positive, got ${desc.maxDuration}")
      else Right(desc)

given Codec[LobsterDesc] =
  val derived = Codec.derived[LobsterDesc]
  derived.emap: desc =>
    if desc.maxIncomingBatchSize > 0 then Right(desc)
    else Left(s"maxIncomingBatchSize must be strictly positive, got ${desc.maxIncomingBatchSize}")

enum ConfigError:
  case TomlParseError(error: Parse.Error)
  case MissingVariables(vars: List[String])

private val extensions: Set[Extension] = Set(Extension.MultiLineInlineTables)

private val environmentVariable = Regex(raw"\$$\{([A-Z0-9_]+)(:-([^}]*))?\}")

private def resolve(text: String, env: Map[String, String]): Either[ConfigError, String] =
  val variables = environmentVariable.findAllMatchIn(text).toList

  val (missing, resolved) = variables.partitionEither: m =>
    val key = m.group(1)
    env.get(key).fold(Left(key))(value => Right(key -> value))

  if missing.nonEmpty
  then Left(ConfigError.MissingVariables(missing.distinct))
  else
    val completions = resolved.toMap

    Right(environmentVariable.replaceAllIn(text, m => completions(m.group(1))))

private def parseAs[A: Codec: DefaultParams](toml: String): Either[ConfigError, A] =
  Toml.parseAs[A](toml, extensions).leftMap(ConfigError.TomlParseError.apply)

def parse(toml: String, env: Map[String, String] = Map.empty): Either[ConfigError, LobsterDesc] =
  resolve(toml, env).flatMap(parseAs[LobsterDesc])
