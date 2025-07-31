package lobster.scripting.dsl

import cats.effect.IO
import cats.effect.IOApp
import lobster.*
// Exports to have a smooth experience when using the DSL
export lobster.Version
import org.http4s.BasicCredentials
import org.http4s.Uri
export scala.concurrent.duration.FiniteDuration
export scala.concurrent.duration.FiniteDuration.*
export scribe.Level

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
    version: Version = Version.V2
): RemoteDesc =
  RemoteDesc.Endpoint(
    name,
    uri,
    Option.when(path.nonEmpty)(path),
    Option.when(authToken.nonEmpty)(authToken),
    healthCheck,
    version
  )

def balance(remotes: (RemoteDesc, Int)*): RemoteDesc =
  RemoteDesc.LoadBalancer(remotes.toList)

def switch(default: RemoteDesc)(remotes: (String, RemoteDesc)*): RemoteDesc =
  RemoteDesc.Switch(remotes.toList, default)

extension (desc: RemoteDesc)

  def fallback(fallback: RemoteDesc): RemoteDesc =
    RemoteDesc.FallBack(desc, fallback)

  def jrpcFailover(secondary: RemoteDesc, f: JrpcResponseFilter = JrpcResponseFilter.IsError): RemoteDesc =
    RemoteDesc.JrpcFailover(desc, secondary, f)

  def rewrite(mapping: (String, String)*): RemoteDesc =
    RemoteDesc.Rewrite(desc, mapping.toMap)

def defaultRedirect(
    uri: String,
    authToken: String = ""
): DefaultRedirect =
  DefaultRedirect(
    Uri.unsafeFromString(uri),
    Option.when(authToken.nonEmpty)(BasicCredentials.fromString(authToken).get)
  )

def startProxy(desc: RemoteDesc, logLevel: Level = Level.Info, defaultRedirect: Option[DefaultRedirect] = None): Unit =
  val app = new IOApp.Simple:
    override def run: IO[Unit] = Lobster.of(desc, minimumLogLevel = logLevel, defaultRedirect = defaultRedirect)
  app.main(Array.empty)
