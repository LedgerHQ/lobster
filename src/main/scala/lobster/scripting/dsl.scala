package lobster.scripting.dsl

import lobster.JrpcResponseFilter
import lobster.RemoteDesc
export scala.concurrent.duration.FiniteDuration
export scala.concurrent.duration.FiniteDuration.*

def endpoint(uri: String, authToken: String = ""): RemoteDesc =
  RemoteDesc.Endpoint(uri, authToken)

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

  def healthCheck(method: String, period: FiniteDuration): RemoteDesc =
    RemoteDesc.HealthCheck(desc, method, period)

  def rewrite(mapping: (String, String)*): RemoteDesc =
    RemoteDesc.Rewrite(desc, mapping.toMap)
