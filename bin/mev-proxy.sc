//> using jar "../target/lobster-uber.jar"
//> using dep org.slf4j:slf4j-simple:2.0.16

import cats.effect.*
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*
import lobster.*
import lobster.circuitbreaker.*
import lobster.events.*
import lobster.http4s.*
import lobster.logger.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.Uri
import org.http4s.client.Client
import scala.concurrent.duration.*
import lobster.http4s.ServerSetup.run
import org.typelevel.log4cats.extras.LogLevel

// sanity check
val expectedEnv = Set("REGULAR_NODE_URI", "MEV_NODE_URI")
val envIsSet    = expectedEnv.forall(sys.env.contains) // true
if !envIsSet then throw new Exception(s"Please set env with those vars: $expectedEnv")

val regularNodeUri      = Uri.unsafeFromString(sys.env("REGULAR_NODE_URI"))
val mevProtectedNodeUri = Uri.unsafeFromString(sys.env("MEV_NODE_URI"))

def is500(response: HttpResponse): Boolean = response match {
  case JrpcResponse(status, _) => status >= 500 && status < 600
  case _                       => false
}

def bareRegularNode(client: Client[IO]): Remote = {
  Http4sRemote.builder(client, regularNodeUri)
}

// create the mev protected remote
// it's protected with a circuit breaker that will open on 500 responses and IO failures
def mevProtectedNode(client: Client[IO]): Remote = {
  val mevProtectedCbConf   = CircuitBreakerRemote.Config.default.copy(
    maxFailures = 3, // it's called only on "send" so we are aggressive
    resetTimeout = 1.minute,
    onClosed = IO.println("󱃙 MEV protection active ✅"),
    onOpen = IO.println("󰺟 MEV protection disabled ❌")
  )
  val bareMevProtectedNode = Http4sRemote.builder(client, mevProtectedNodeUri)
  // the circuit breaker will fail on "normal" IO failures (like timeout) and on 500 responses
  CircuitBreakerRemote.build(bareMevProtectedNode, is500, mevProtectedCbConf).unsafeRunSync()
}

// when the MEV node is down, we fall back to the regular node
def fallbackWhenMevIsDown(mevProtectedNode: Remote, regularNode: Remote): Remote = Fallback(mevProtectedNode, regularNode)

def switchOnMevForSendTx(mevProtectedNode: Remote, regularNode: Remote): Remote = {
  // for eth_sendRawTransaction we use the MEV node, otherwise the regular node
  JrpcMethodSwitcher(Map("eth_sendRawTransaction" -> mevProtectedNode), regularNode)
}

// create a remote that:
// - uses the MEV node for eth_sendRawTransaction, except when it's down, then it falls back to the regular node
// - uses the regular node for all other methods
def assembleRemotes(client: Client[IO], publish: Event => IO[Unit] ): Remote = {
  val regularNode                = bareRegularNode(client)
  val fallbackedMevProtectedNode = fallbackWhenMevIsDown(mevProtectedNode(client), regularNode)
  switchOnMevForSendTx(fallbackedMevProtectedNode, regularNode)
}

def createEmberClient: ResourceIO[Client[IO]] = EmberClientBuilder.default[IO].build
val assembled = for
  client <- createEmberClient
  bus <- EventBus.apply.toResource
  subscriber <- bus.subscribe
  logger = eventLogger(subscriber, _ => LogLevel.Info)
  _ <- logger.compile.drain.background.useForever.toResource
yield assembleRemotes(client, bus.publish)
run(assembled)
