package lobster.scripting.dsl

import lobster.HttpRequest
import lobster.HttpResponse
import lobster.JrpcResponse
import lobster.RemoteDesc
import lobster.Response
export scala.concurrent.duration.FiniteDuration
export scala.concurrent.duration.FiniteDuration.*

def endpoint(uri: String, authToken: String = ""): RemoteDesc =
  RemoteDesc.Endpoint(uri, authToken)

def balance(remotes: (RemoteDesc, Int)*): RemoteDesc =
  RemoteDesc.LoadBalancer(remotes.toList)

def switch(default: RemoteDesc)(remotes: (String, RemoteDesc)*): RemoteDesc =
  RemoteDesc.Switch(remotes.toList, default)

extension (desc: RemoteDesc)
  def circuit(
      maxFailures: Int,
      resetTimeout: FiniteDuration,
      maxResetTimeout: FiniteDuration,
      openWhen: Response => Boolean
  ): RemoteDesc =
    RemoteDesc.CircuitBreaker(desc, maxFailures, resetTimeout, maxResetTimeout, Some(openWhen))

  def circuit(maxFailures: Int, resetTimeout: FiniteDuration, maxResetTimeout: FiniteDuration): RemoteDesc =
    RemoteDesc.CircuitBreaker(desc, maxFailures, resetTimeout, maxResetTimeout, None)

  def fallback(fallback: RemoteDesc): RemoteDesc =
    RemoteDesc.FallBack(desc, fallback)

  def jrpcFailover(secondary: RemoteDesc, f: JrpcResponse => Boolean = _.error.isDefined): RemoteDesc =
    RemoteDesc.JrpcFailover(desc, secondary, f)

  def mapRequest(f: HttpRequest => HttpRequest): RemoteDesc =
    RemoteDesc.MapRequest(desc, f)

  def mapResponse(f: Response => Response): RemoteDesc =
    RemoteDesc.MapResponse(desc, f)

  def trace: RemoteDesc = RemoteDesc.Tracer(desc)

  def healthCheck(method: String, period: FiniteDuration): RemoteDesc =
    RemoteDesc.HealthCheck(desc, method, period)

  def rewrite(mapping: (String, String)*): RemoteDesc =
    RemoteDesc.Rewrite(desc, mapping.toMap)

def isInternalServerError(response: Response): Boolean = response match
  case HttpResponse(status, _) => status >= 500 && status < 600
  case _                       => false
