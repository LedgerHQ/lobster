package lobster.http4s
import lobster.*
import lobster.LoadBalancer
import lobster.circuitbreaker.CircuitBreakerRemote
import lobster.scripting.dsl.*
import scala.concurrent.duration.*

class InterpreterTest extends munit.CatsEffectSuite {
  test("can interpret all known remotes") {
    val interpreter = http4sInterpreter(null, null)
    for
      endpointRemote <- interpreter.runA(endpoint("http://foo"))
      _ = assert(endpointRemote.isInstanceOf[Http4sRemote])
      cbRemote <- interpreter.runA(endpoint("http://foo").circuit(1, 1.second, 1.second))
      _ = assert(cbRemote.isInstanceOf[CircuitBreakerRemote])
      lbRemote <- interpreter.runA(balance(endpoint("http://foo") -> 1, endpoint("http://bar") -> 1))
      _ = assert(lbRemote.isInstanceOf[LoadBalancer])
      fallbackRemote <- interpreter.runA(endpoint("http://foo").fallback(endpoint("http://bar")))
      _ = assert(fallbackRemote.isInstanceOf[Fallback])
      jrpcFailoverRemote <- interpreter.runA(
        endpoint("http://foo").jrpcFailover(endpoint("http://bar"), _.error.isDefined)
      )
      _ = assert(jrpcFailoverRemote.isInstanceOf[JrpcFailover])
      switchRemote <- interpreter.runA(switch(endpoint("http://foo"))("foo" -> endpoint("http://foo")))
      _ = assert(switchRemote.isInstanceOf[Switch])
      mapRequestRemote <- interpreter.runA(endpoint("http://foo").mapRequest(req => req))
      _ = assert(mapRequestRemote.isInstanceOf[Http4sRemote])
      mapResponseRemote <- interpreter.runA(endpoint("http://foo").mapResponse(resp => resp))
      _ = assert(mapResponseRemote.isInstanceOf[Http4sRemote])
      traceRemote <- interpreter.runA(endpoint("http://foo").trace)
      _ = assert(traceRemote.isInstanceOf[Http4sRemote])
    yield ()
  }
}
