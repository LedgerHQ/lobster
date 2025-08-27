package lobster
package config

import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port
import io.circe.Json
import lobster.desc.*
import scala.concurrent.duration.FiniteDuration
import scribe.Level
import toml.*
import toml.Value.*

extension [A](codec: Codec[A])
  def emap[B](f: A => Either[String, B]): Codec[B] = Codec: (value, defaults, index) =>
    codec(value, defaults, index).flatMap { a =>
      f(a) match
        case Right(b)  => Right(b)
        case Left(err) => Left(Nil -> s"Error at index $index: $err")
    }

  def orElse(other: Codec[A]): Codec[A] = Codec: (value, defaults, index) =>
    codec(value, defaults, index) orElse other(value, defaults, index)

extension (dummy: Codec.type)
  def discriminated[A](discriminator: String)(cases: String => Tbl => Either[Parse.Error, A]): Codec[A] =
    Codec: (value, _, _) =>
      value match
        case table: Tbl =>
          table.values.get(discriminator) match
            case Some(Str(value)) => cases(value)(table.copy(values = table.values - discriminator))
            case _                => Left(Nil -> s"Missing discriminator field '$discriminator'")
        case _ => Left(Nil -> s"Expected a table")

given Codec[WireRequest] = Codec: (value, defaults, index) =>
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

given Codec[HealthCheckActionDesc.CheckHttp] = Codec.derived
given Codec[HealthCheckActionDesc.CheckJrpc] = Codec.derived

given Codec[HealthCheckActionDesc] = Codec.discriminated("type"):
  case "CheckHttp" => Toml.parseAs[HealthCheckActionDesc.CheckHttp].apply
  case "CheckJrpc" => Toml.parseAs[HealthCheckActionDesc.CheckJrpc].apply

given Codec[FiniteDuration] = Codec: (value, defaults, index) =>
  value match
    case Str(s) =>
      try Right(scala.concurrent.duration.Duration(s).asInstanceOf[FiniteDuration])
      catch case _: Exception => Left(Nil -> s"Invalid duration format at index $index: $s")
    case _ => Left(Nil -> s"Expected a string for FiniteDuration at index $index")

given Codec[HealthCheckDesc.Periodic] = Codec.derived

given Codec[HealthCheckDesc] =
  Codec.discriminated("type"):
    case "AlwaysEnabled"  => _ => Right(HealthCheckDesc.AlwaysEnabled)
    case "AlwaysDisabled" => _ => Right(HealthCheckDesc.AlwaysDisabled)
    case "Periodic"       => Toml.parseAs[HealthCheckDesc.Periodic].apply

given Codec[WeightedRemote] = Codec.derived
given Codec[SwitchBranch]   = Codec.derived

given Codec[Version] =
  Codec.stringCodec.emap:
    case "V1" => Right(Version.V1)
    case "V2" => Right(Version.V2)
    case _    => Left(s"Expected 'V1' or 'V2' for Version")

given Codec[JrpcResponseFilter.Not] = Codec.derived

given Codec[JrpcResponseFilter] = Codec: (value, defaults, index) =>
  value match
    case table: Tbl =>
      table.values.get("type") match
        case Some(value) =>
          value match
            case Str("IsError")   => Right(JrpcResponseFilter.IsError)
            case Str("IsSuccess") => Right(JrpcResponseFilter.IsSuccess)
            case Str("Not")       => Toml.parseAs[JrpcResponseFilter.Not](table)
            case _                => Left(Nil -> s"Unknown 'type' field for JrpcResponseFilter at index $index")

        case None => Left(Nil -> s"Missing 'type' field for JrpcResponseFilter at index $index")
    case _ => Left(Nil -> s"Expected a table for JrpcResponseFilter at index $index")

given Codec[FlatRemoteDesc.Ref]          = Codec.derived
given Codec[FlatRemoteDesc.Endpoint]     = Codec.derived
given Codec[FlatRemoteDesc.LoadBalancer] = Codec.derived
given Codec[FlatRemoteDesc.FallBack]     = Codec.derived
given Codec[FlatRemoteDesc.Failover]     = Codec.derived
given Codec[FlatRemoteDesc.Switch]       = Codec.derived
given Codec[FlatRemoteDesc.Rewrite]      = Codec.derived

given Codec[FlatRemoteDesc] =
  val discriminated = Codec.discriminated("type"):
    case "Ref"          => Toml.parseAs[FlatRemoteDesc.Ref].apply
    case "Endpoint"     => Toml.parseAs[FlatRemoteDesc.Endpoint].apply
    case "LoadBalancer" => Toml.parseAs[FlatRemoteDesc.LoadBalancer].apply
    case "FallBack"     => Toml.parseAs[FlatRemoteDesc.FallBack].apply
    case "JrpcFailover" => Toml.parseAs[FlatRemoteDesc.Failover].apply
    case "Switch"       => Toml.parseAs[FlatRemoteDesc.Switch].apply
    case "Rewrite"      => Toml.parseAs[FlatRemoteDesc.Rewrite].apply

  val shortRef = Codec.stringCodec.emap: str =>
    if str.startsWith("&") then Right(FlatRemoteDesc.Ref(str.drop(1)))
    else Left(s"Expected a reference starting with '&', got: $str")

  shortRef `orElse` discriminated

given Codec[TopologyDesc] = Codec.derived

given Codec[Host] =
  Codec.stringCodec.emap: str =>
    Host.fromString(str) match
      case Some(host) => Right(host)
      case None       => Left(s"Invalid host: $str")

given Codec[Port] =
  Codec.intCodec.emap: port =>
    Port.fromInt(port).toRight(s"Port number out of range: $port")

given Codec[Level] =
  Codec.stringCodec.emap: str =>
    Level.get(str).toRight(s"Invalid log level: $str")

given Codec[Telemetry.Enabled] =
  Codec.stringCodec.emap: str =>
    str match
      case "Yes" => Right(Telemetry.Enabled.Yes)
      case "No"  => Right(Telemetry.Enabled.No)
      case _     => Left(s"Expected 'Yes' or 'No' for Telemetry.Enabled, got: $str")

given Codec[FlatLobsterDesc] = Codec.derived

enum ConfigError:
  case TomlParseError(error: Parse.Error)
  case CompileError(err: TopologyCompiler.CompileError)

val extensions: Set[Extension] = Set(Extension.MultiLineInlineTables)

def parseTopology(toml: String): Either[ConfigError, RemoteDesc] =
  for
    topology <- Toml.parseAs[TopologyDesc](toml, extensions).leftMap(ConfigError.TomlParseError.apply)
    desc     <- TopologyCompiler.compile(topology).leftMap(ConfigError.CompileError.apply)
  yield desc

def parse(toml: String): Either[ConfigError, LobsterDesc] =
  for
    flatDesc <- Toml.parseAs[FlatLobsterDesc](toml, extensions).leftMap(ConfigError.TomlParseError.apply)
    desc     <- flatDesc.toLobsterDesc.leftMap(ConfigError.CompileError.apply)
  yield desc
