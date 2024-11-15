//> using jar "../target/lobster-uber.jar"
import lobster.*
import lobster.Branch.*
import lobster.circuitbreaker.*
import lobster.circuitbreaker.CircuitBreakerRemote.*
import lobster.events.*
import lobster.logger.*
import lobster.scripting.*

import scala.concurrent.duration.*

val expectedEnv = Set("REGULAR_NODE_URI", "MEV_NODE_URI")
val envIsSet    = expectedEnv.forall(sys.env.contains) // true
if !envIsSet then throw new Exception(s"Please set env with those vars: $expectedEnv")

// create a remote that:
//   when the jrpc method is eth_sendRawTransaction and there is a query param `mevProtected=true`,
//     then the MEV protected node is used,
//       except when it's down, then it falls back to the regular node.
//   otherwise, the regular node is used
def mevProxy: Topology = {
  val mevCbConfig = CircuitBreakerRemote.Config(
    maxFailures = 3, // it's called only on "send" so we are aggressive
    resetTimeout = 1.minute,
    onClosed = lobsterLogger.warn("󱃙 MEV protection is active ✅"),
    onOpen = lobsterLogger.warn("󰺟 MEV protection is disabled ❌"),
    // the circuit breaker will fail on "normal" IO failures (like timeout) and on 500 responses
    openWhen = Some(isInternalServerError)
  )
  http(sys.env("MEV_NODE_URI"))
    .protect(mevCbConfig)
    .map { mevProtected =>
      val regularNode                = http(sys.env("REGULAR_NODE_URI"))
      // whenever the MEV node is down, we fall back to the regular node
      val fallbackMevProtectedNode = Fallback(primary = mevProtected, secondary = regularNode)
      // when 
      Branch(
        Predicate.method("eth_sendRawTransaction") && Predicate.queryParam("mevProtected"->"true"),
        fallbackMevProtectedNode, regularNode)
    }
}

quickRun(mevProxy)
