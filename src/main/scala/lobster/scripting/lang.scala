package lobster.scripting.lang

import fastparse.*
import fastparse.ScriptWhitespace.*
import lobster.*
import scala.concurrent.duration.FiniteDuration

object RemoteDescParser:
  def string[$: P]: P[String] =
    import fastparse.NoWhitespace._
    P("\"" ~ CharsWhile(_ != '"').! ~ "\"")

  def identifier[$: P]: P[String] =
    P(CharsWhile(c => c.isUnicodeIdentifierPart).!)

  def integer[$: P]: P[Int] =
    P(CharsWhileIn("0-9").!.map(_.toInt))

  def duration[$: P]: P[FiniteDuration] =
    P(integer ~ identifier).map(FiniteDuration(_, _))

  def named[$: P, A](key: String, value: P[A]): P[A] =
    P(key ~ ":" ~ value)

  def struct[$: P, A](name: String, value: P[A]): P[A] =
    P(name ~ "{" ~ value ~ "}")

  def endpoint[$: P]: P[RemoteDesc] =
    P("Endpoint" ~ "{" ~ "uri" ~ ":" ~ string ~ ("," ~ "auth" ~ ":" ~ string).? ~ "}")
      .map(RemoteDesc.Endpoint.apply)

  def switch[$: P]: P[RemoteDesc] =
    P("Switch" ~ "{" ~ (identifier ~ "->" ~ remoteDesc).rep(1) ~ "default" ~ "->" ~ remoteDesc ~ "}")
      .map(RemoteDesc.Switch.apply)

  def loadBalancer[$: P]: P[RemoteDesc] =
    P(struct("LoadBalancer", (remoteDesc ~ "->" ~ integer).rep(1)))
      .map(RemoteDesc.LoadBalancer.apply)

  def httpResponseFilter[$: P]: P[HttpResponseFilter] =
    def rec[$: P]: P[HttpResponseFilter] = statusRange

    def statusRange[$: P]: P[HttpResponseFilter] =
      P("StatusRange" ~ "(" ~ integer ~ "," ~ integer ~ ")").map(HttpResponseFilter.StatusRange.apply)

    rec

  def circuit[$: P]: P[RemoteDesc] =
    P(
      struct(
        "CircuitBreaker",
        named("guarded", remoteDesc)
          ~ "," ~ named("max_failures", integer)
          ~ "," ~ named("reset_timeout", duration)
          ~ "," ~ named("max_reset_timeout", duration)
          ~ ("," ~ named("open_when", httpResponseFilter)).?
      )
    )
      .map(RemoteDesc.CircuitBreaker.apply)

  def fallback[$: P]: P[RemoteDesc] =
    P(struct("Fallback", named("primary", remoteDesc) ~ "," ~ named("fallback", remoteDesc)))
      .map(RemoteDesc.FallBack.apply)

  def jrpcResponseFilter[$: P]: P[JrpcResponseFilter] =
    def rec[$: P]: P[JrpcResponseFilter] = P(isError | isSuccess | not)

    def isError[$: P]: P[JrpcResponseFilter] = P("IsError").map(_ => JrpcResponseFilter.IsError)

    def isSuccess[$: P]: P[JrpcResponseFilter] = P("IsSuccess").map(_ => JrpcResponseFilter.IsSuccess)

    def not[$: P]: P[JrpcResponseFilter] = P("Not" ~ "(" ~ rec ~ ")").map(JrpcResponseFilter.Not.apply)

    rec

  def failover[$: P]: P[RemoteDesc] =
    P(
      struct(
        "JrpcFailover",
        named("primary", remoteDesc) ~ "," ~
          named("fallback", remoteDesc) ~ "," ~
          named("filter", jrpcResponseFilter)
      )
    )
      .map(RemoteDesc.JrpcFailover.apply)

  def healthCheck[$: P]: P[RemoteDesc] =
    P(
      struct(
        "HealthCheck",
        named("remote", remoteDesc) ~ "," ~
          named("method", identifier) ~ "," ~
          named("period", duration)
      )
    )
      .map(RemoteDesc.HealthCheck.apply)

  def rewrite[$: P]: P[RemoteDesc] =
    P(
      struct(
        "Rewrite",
        named("remote", remoteDesc) ~ "," ~
          struct("mapping", (identifier ~ "->" ~ identifier).rep(1))
      )
    )
      .map(RemoteDesc.Rewrite.apply)

  def remoteDesc[$: P]: P[RemoteDesc] =
    endpoint | switch // | loadBalancer | circuit | fallback | failover | healthCheck | rewrite

  def parseJrpcFilter(input: String): Parsed[JrpcResponseFilter] =
    fastparse.parse(input, jrpcResponseFilter(using _))

  def parseHttpFilter(input: String): Parsed[HttpResponseFilter] =
    fastparse.parse(input, httpResponseFilter(using _))

  def parse(input: String): Parsed[RemoteDesc] =
    fastparse.parse(input, remoteDesc(using _), verboseFailures = true)
