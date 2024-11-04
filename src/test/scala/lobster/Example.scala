package lobster

import cats.effect.*
import lobster.*
import lobster.circuitbreaker.*
import lobster.circuitbreaker.CircuitBreakerRemote.*
import lobster.events.*
import lobster.http4s.*
import lobster.logger.*
import lobster.syntax.*
import org.http4s.Uri
import org.http4s.client.Client
import scala.concurrent.duration.*

def is500(response: HttpResponse): Boolean = response match {
  case JrpcResponse(status, _) => status >= 500 && status < 600
  case _                       => false
}

def regularNodeUri      = Uri.unsafeFromString("http://localhost:8545")
def mevProtectedNodeUri = Uri.unsafeFromString("http://localhost:8546")

// create a remote that:
// - uses the MEV node for eth_sendRawTransaction, except when it's down, then it falls back to the regular node
// - uses the regular node for all other methods
def mevProxy(using client: Client[IO],  publish: Event => IO[Unit]): IO[Remote] = {
  val mevCbConfig = CircuitBreakerRemote.Config(
    maxFailures = 3, // it's called only on "send" so we are aggressive
    resetTimeout = 1.minute,
    onClosed = lobsterLogger.warn("󱃙 MEV protection is active ✅"),
    onOpen = lobsterLogger.warn("󰺟 MEV protection is disabled ❌"),
    // the circuit breaker will fail on "normal" IO failures (like timeout) and on 500 responses
    openWhen = Some(is500)
  )
  Http4sRemote
    .builder(client, mevProtectedNodeUri)
    .protect(mevCbConfig)
    .map { mevProtected =>
      val regularNode                = Http4sRemote.builder(client, regularNodeUri)
      // when the MEV node is down, we fall back to the regular node
      val fallbackMevProtectedNode = Fallback(primary = mevProtected, secondary = regularNode)
      // for eth_sendRawTransaction we use the MEV node, otherwise the regular node
      JrpcMethodSwitcher(Map("eth_sendRawTransaction" -> fallbackMevProtectedNode), regularNode)
        // the root remote trace all requests/responses
        .trace
    }
}

object Example extends ResourceApp:
  override def run(args: List[String]) = quickRun(mevProxy)
