package lobster
package config

import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port
import io.circe.Json
import lobster.desc.*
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

  def widen[B >: A]: Codec[B] = codec.asInstanceOf[Codec[B]]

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
        case _ => Left(Nil -> s"Expected a table")

given Codec[WireRequest] = Codec: (value, _, index) =>
  value match
    case table: Tbl =>
      val id = table.values.get("id") match
        case Some(Num(n)) => Right(RequestID.Num(n.toInt))
        case Some(Str(s)) => Right(RequestID.Txt(s))
        case Some(_) => Left(Nil -> s"Invalid 'id' field for WireRequest at index $index, expected number or string")
        case None    => Left(Nil -> s"Missing 'id' field for WireRequest at index $index")

      val method = table.values.get("method") match
        case Some(Str(s)) => Right(s)
        case Some(_)      => Left(Nil -> s"Invalid 'method' field for WireRequest at index $index, expected string")
        case None         => Left(Nil -> s"Missing 'method' field for WireRequest at index $index")

      val params: Either[Parse.Error, Option[Json]] = table.values.get("params") match
        case Some(_) => ???
        case None    => Right(None)

      (id, method, params).mapN(WireRequest(_, _, _))

    case _ => Left(Nil -> s"Expected a table for WireRequest at index $index")

given [T](using codec: Codec[T]): Codec[List[(String, T)]] = Codec:
  case (Value.Tbl(value), _, _) =>
    value.foldLeft(Right(List.empty): Either[Parse.Error, List[(String, T)]]) {
      case (Left(l), _)       => Left(l)
      case (Right(r), (k, v)) =>
        codec(v, Map.empty, 0) match {
          case Left((a, m)) => Left((k +: a, m))
          case Right(v2)    => Right(r :+ (k -> v2))
        }
    }

  case (value, _, _) =>
    Left((List.empty, s"Table expected, $value provided"))

given Codec[HealthCheckActionDesc.CheckHttp] = Codec.derived
given Codec[HealthCheckActionDesc.CheckJrpc] = Codec.derived

given Codec[HealthCheckActionDesc] = Codec.discriminated("type"):
  case "CheckHttp" => Codec.summon[HealthCheckActionDesc.CheckHttp].widen
  case "CheckJrpc" => Codec.summon[HealthCheckActionDesc.CheckJrpc].widen

given Codec[FiniteDuration] =
  Codec.stringCodec.emapTry: str =>
    Try(scala.concurrent.duration.Duration(str).asInstanceOf[FiniteDuration])

given Codec[HealthCheckDesc.Periodic] = Codec.derived

given Codec[HealthCheckDesc] =
  Codec.discriminated("type"):
    case "AlwaysEnabled"  => Codec.constant(HealthCheckDesc.AlwaysEnabled)
    case "AlwaysDisabled" => Codec.constant(HealthCheckDesc.AlwaysDisabled)
    case "Periodic"       => Codec.summon[HealthCheckDesc.Periodic].widen

given Codec[WeightedRemote] = Codec.derived
given Codec[SwitchBranch]   = Codec.derived

given Codec[Version] =
  Codec.stringCodec.emap:
    case "V1" => Right(Version.V1)
    case "V2" => Right(Version.V2)
    case _    => Left(s"Expected 'V1' or 'V2' for Version")

given Codec[JrpcResponseFilter.Not] = Codec.derived

given Codec[JrpcResponseFilter] = Codec.discriminated("type"):
  case "IsError"   => Codec.constant(JrpcResponseFilter.IsError)
  case "IsSuccess" => Codec.constant(JrpcResponseFilter.IsSuccess)
  case "Not"       => Codec.summon[JrpcResponseFilter.Not].widen

given Codec[FlatRemoteDesc.Ref]          = Codec.derived
given Codec[FlatRemoteDesc.Endpoint]     = Codec.derived
given Codec[FlatRemoteDesc.LoadBalancer] = Codec.derived
given Codec[FlatRemoteDesc.FallBack]     = Codec.derived
given Codec[FlatRemoteDesc.Failover]     = Codec.derived
given Codec[FlatRemoteDesc.Switch]       = Codec.derived
given Codec[FlatRemoteDesc.Rewrite]      = Codec.derived
given Codec[FlatRemoteDesc.Instrumented] = Codec.derived

given Codec[FlatRemoteDesc] =
  val discriminated = Codec.discriminated("type"):
    case "Ref"          => Codec.summon[FlatRemoteDesc.Ref].widen
    case "Endpoint"     => Codec.summon[FlatRemoteDesc.Endpoint].widen
    case "LoadBalancer" => Codec.summon[FlatRemoteDesc.LoadBalancer].widen
    case "FallBack"     => Codec.summon[FlatRemoteDesc.FallBack].widen
    case "JrpcFailover" => Codec.summon[FlatRemoteDesc.Failover].widen
    case "Switch"       => Codec.summon[FlatRemoteDesc.Switch].widen
    case "Rewrite"      => Codec.summon[FlatRemoteDesc.Rewrite].widen
    case "Instrumented" => Codec.summon[FlatRemoteDesc.Instrumented].widen

  val shortRef = Codec.stringCodec.map: str =>
    FlatRemoteDesc.Ref(str)

  shortRef `orElse` discriminated

given Codec[FlatFrontendDesc] = Codec.derived

given Codec[TopologyDesc.SingleEndpoint]    = Codec.derived
given Codec[TopologyDesc.MultipleEndpoints] = Codec.derived

given Codec[TopologyDesc] =
  Codec.summon[TopologyDesc.SingleEndpoint].widen
    `orElse` Codec.summon[TopologyDesc.MultipleEndpoints].widen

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

given Codec[Level] =
  Codec.stringCodec.emap: str =>
    Level.get(str).toRight(s"Invalid log level: $str")

given Codec[Telemetry.Enabled] =
  Codec.stringCodec.emap:
    case "Yes" => Right(Telemetry.Enabled.Yes)
    case "No"  => Right(Telemetry.Enabled.No)
    case str   => Left(s"Expected 'Yes' or 'No' for Telemetry.Enabled, got: $str")

given Codec[ParserMode] =
  Codec.stringCodec.emap {
    case "Strict"  => Right(ParserMode.Strict)
    case "Lenient" => Right(ParserMode.Lenient)
    case str       => Left(s"Expected 'Strict' or 'Lenient' for ParsingRequest, got: $str")
  }

given Codec[FlatLobsterDesc] = Codec.derived

enum ConfigError:
  case TomlParseError(error: Parse.Error)
  case MissingVariables(vars: List[String])
  case CompileError(err: TopologyCompiler.CompileError)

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

def parseTopology(toml: String, env: Map[String, String] = Map.empty): Either[ConfigError, Map[String, FrontendDesc]] =
  for
    resolved <- resolve(toml, env)
    topology <- parseAs[TopologyDesc.SingleEndpoint](resolved) orElse
      parseAs[TopologyDesc.MultipleEndpoints](resolved)
    desc <- TopologyCompiler.compile(topology).leftMap(ConfigError.CompileError.apply)
  yield desc

def parse(toml: String, env: Map[String, String] = Map.empty): Either[ConfigError, LobsterDesc] =
  for
    resolved <- resolve(toml, env)
    flatDesc <- parseAs[FlatLobsterDesc](resolved)
    desc     <- flatDesc.toLobsterDesc.leftMap(ConfigError.CompileError.apply)
  yield desc
