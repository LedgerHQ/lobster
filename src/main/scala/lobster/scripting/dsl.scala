package lobster.scripting.dsl

import cats.effect.IO
import cats.effect.IOApp
import lobster.*
import lobster.ParserMode.Strict
import lobster.desc.*

// Exports to have a smooth experience when using the DSL
// format: off
export lobster.Version
export scala.concurrent.duration.FiniteDuration
export scala.concurrent.duration.FiniteDuration.*
export scribe.Level
// format: on

object Checks:
  def enabled: HealthCheckDesc                          = HealthCheckDesc.AlwaysEnabled
  def disabled: HealthCheckDesc                         = HealthCheckDesc.AlwaysDisabled
  def http(path: String): HealthCheckActionDesc         = HealthCheckActionDesc.CheckHttp(path)
  def jrpc(request: WireRequest): HealthCheckActionDesc = HealthCheckActionDesc.CheckJrpc(request)

extension (desc: HealthCheckActionDesc)
  def every(period: FiniteDuration): HealthCheckDesc =
    HealthCheckDesc.Periodic(desc, period)

def endpoint(
    name: String,
    uri: String,
    path: String = "",
    authToken: String = "",
    healthCheck: HealthCheckDesc = Checks.enabled,
    version: Version = Version.V2,
    ignoreInvalidCert: Boolean = false,
    timeout: Option[FiniteDuration] = None
): RemoteDesc =
  RemoteDesc.Endpoint(
    name,
    uri,
    Option.when(path.nonEmpty)(path),
    Option.when(authToken.nonEmpty)(authToken),
    healthCheck,
    version,
    ignoreInvalidCert,
    timeout
  )

def balance(remotes: (RemoteDesc, Int)*): RemoteDesc =
  RemoteDesc.LoadBalancer(remotes.toList)

def switch(default: RemoteDesc)(remotes: (String, RemoteDesc)*): RemoteDesc =
  RemoteDesc.Switch(remotes.toList, default)

extension (desc: RemoteDesc)

  def fallback(fallback: RemoteDesc): RemoteDesc =
    RemoteDesc.FallBack(desc, fallback)

  def jrpcFailover(secondary: RemoteDesc, f: JrpcResponseFilter = JrpcResponseFilter.IsError): RemoteDesc =
    RemoteDesc.Failover(desc, secondary, f)

  def rewrite(mapping: (String, String)*): RemoteDesc =
    RemoteDesc.Rewrite(desc, mapping.toMap)

def startProxy(desc: LobsterDesc): Unit =
  val app = new IOApp.Simple:
    override def run: IO[Unit] = Lobster.of(desc)
  app.main(Array.empty)

def startProxy(remote: RemoteDesc, logLevel: Level = Level.Info, parsing: ParserMode = Strict): Unit =
  // val desc = LobsterDesc(remote, minimumLogLevel = logLevel, parsing = parsing)
  startProxy(???)
