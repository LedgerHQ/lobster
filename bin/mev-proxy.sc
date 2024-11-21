//> using jar "../target/lobster-uber.jar"
import lobster.*
import lobster.Branch.*
import lobster.circuitbreaker.*
import lobster.circuitbreaker.CircuitBreakerRemote.*
import lobster.events.*
import lobster.ledger.*
import lobster.log4cats.*
import lobster.scripting.*
import scala.concurrent.duration.*

val expectedEnv       = Set("REGULAR_NODE_HOST", "REGULAR_NODE_PORT", "MEV_NODE_URI")
lazy val envMissing   = expectedEnv.diff(sys.env.keySet)
lazy val errorMessage = s"""Missing env vars:
                           | - expected: $expectedEnv
                           | - missing $envMissing""".stripMargin
if envMissing.nonEmpty then throw new Exception(errorMessage)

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
  http(sys.env("MEV_NODE_URI")).trace
    .protect(mevCbConfig)
    .map: mevNode =>
      val regularNode              = http(s"http://${sys.env("REGULAR_NODE_HOST")}:${sys.env("REGULAR_NODE_PORT")}")
      // whenever the MEV node is down, we fall back to the regular node
      val fallbackMevProtectedNode = Fallback(primary = mevNode, secondary = regularNode)
        // in case it's the custom jrpc method, we need to rewrite it to the standard one
        .contramap(rewriteMevProtectedSend)
      Branch(
        // either use the custom jrpc method
        Predicate.method("ledger_sendMevProtectedTransaction") ||
          // or use the standard method with a query param
          (Predicate.queryParam("mevProtected"->"true") && Predicate.method("eth_sendRawTransaction")),
        fallbackMevProtectedNode, regularNode)

}

quickPillarsApp(mevProxy)
