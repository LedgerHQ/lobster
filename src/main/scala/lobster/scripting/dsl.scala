package lobster.scripting.dsl

import lobster.HealthCheckDesc
import lobster.JrpcRequest
import lobster.JrpcResponseFilter
import lobster.RemoteDesc
export scala.concurrent.duration.FiniteDuration
export scala.concurrent.duration.FiniteDuration.*

object Checks:
  def enabled: HealthCheckDesc                    = HealthCheckDesc.AlwaysEnabled
  def disabled: HealthCheckDesc                   = HealthCheckDesc.AlwaysDisabled
  def http(path: String): HealthCheckDesc         = HealthCheckDesc.CheckHttp(path)
  def jrpc(request: JrpcRequest): HealthCheckDesc = HealthCheckDesc.CheckJrpc(request)

extension (desc: HealthCheckDesc)
  def every(period: FiniteDuration): HealthCheckDesc =
    HealthCheckDesc.Periodic(desc, period)

def endpoint(
    name: String,
    uri: String,
    authToken: String = "",
    healthCheck: HealthCheckDesc = Checks.enabled
): RemoteDesc =
  RemoteDesc.Endpoint(name, uri, Option.when(authToken.nonEmpty)(authToken), healthCheck)

def balance(remotes: (RemoteDesc, Int)*): RemoteDesc =
  RemoteDesc.LoadBalancer(remotes.toList)

def switch(default: RemoteDesc)(remotes: (String, RemoteDesc)*): RemoteDesc =
  RemoteDesc.Switch(remotes.toList, default)

extension (desc: RemoteDesc)

  def fallback(fallback: RemoteDesc): RemoteDesc =
    RemoteDesc.FallBack(desc, fallback)

  def jrpcFailover(secondary: RemoteDesc, f: JrpcResponseFilter = JrpcResponseFilter.IsError): RemoteDesc =
    RemoteDesc.JrpcFailover(desc, secondary, f)

  def trace: RemoteDesc = RemoteDesc.Tracer(desc)

  def rewrite(mapping: (String, String)*): RemoteDesc =
    RemoteDesc.Rewrite(desc, mapping.toMap)
