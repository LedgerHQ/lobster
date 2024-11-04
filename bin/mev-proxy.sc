//> using jar "../target/lobster-uber.jar"
import lobster.*
import lobster.circuitbreaker.*
import lobster.circuitbreaker.CircuitBreakerRemote.*
import lobster.events.*
import lobster.logger.*
import lobster.scripting.*
import scala.concurrent.duration.*

def is500(response: HttpResponse): Boolean = response match {
  case JrpcResponse(status, _) => status >= 500 && status < 600
  case _                       => false
}

// create a remote that:
// - uses the MEV node for eth_sendRawTransaction, except when it's down, then it falls back to the regular node
// - uses the regular node for all other methods
def mevProxy: Topology = {
  val mevCbConfig = CircuitBreakerRemote.Config(
    maxFailures = 3, // it's called only on "send" so we are aggressive
    resetTimeout = 1.minute,
    onClosed = lobsterLogger.warn("󱃙 MEV protection is active ✅"),
    onOpen = lobsterLogger.warn("󰺟 MEV protection is disabled ❌"),
    // the circuit breaker will fail on "normal" IO failures (like timeout) and on 500 responses
    openWhen = Some(is500)
  )
  http("http://localhost:8546")
    .protect(mevCbConfig)
    .map { mevProtected =>
      val regularNode                = http("http://localhost:8545")
      // when the MEV node is down, we fall back to the regular node
      val fallbackMevProtectedNode = Fallback(primary = mevProtected, secondary = regularNode)
      // for eth_sendRawTransaction we use the MEV node, otherwise the regular node
      JrpcMethodSwitcher(Map("eth_sendRawTransaction" -> fallbackMevProtectedNode), regularNode)
        // the root remote trace all requests/responses
        .trace
    }
}

quickRun(mevProxy)
