//> using jar "./target/lobster-uber.jar"
//> using dep "org.http4s::http4s-ember-server::0.23.28"
//> using dep "org.http4s::http4s-ember-client::0.23.28"
import cats.effect.*
import cats.effect.unsafe.implicits.global // script mode
import cats.syntax.all.*
import com.comcast.ip4s.Port
import com.comcast.ip4s.host
import lobster.*
import lobster.circuitbreaker.*
import lobster.http4s.*
import org.http4s.*
import org.http4s.client.Client
import org.http4s.dsl.io.*
import org.http4s.ember.client.*
import org.http4s.ember.server.*
import org.http4s.server.*
import org.http4s.syntax.all.*
import scala.concurrent.duration.*

// sanity check
val expectedEnv = Set("REGULAR_NODE_URI", "REGULAR_NODE_TOKEN", "MEV_NODE_URI")
val envIsSet    = expectedEnv.forall(sys.env.contains) // true
if !envIsSet then throw new Exception(s"Please set env with those vars: $expectedEnv")

val regularNodeUri      = Uri.unsafeFromString(sys.env("REGULAR_NODE_URI"))
val regalarNodeToken    = sys.env("REGULAR_NODE_TOKEN")
val mevProtectedNodeUri = Uri.unsafeFromString(sys.env("MEV_NODE_URI"))

def is500(response: HttpResponse): Boolean = response match {
  case JrpcResponse(status, _) => status >= 500 && status < 600
  case _                       => false
}

def bareRegularNode(client: Client[IO]): Remote = {
  Http4sRemote.builder.withAuthToken(regalarNodeToken)(client, regularNodeUri)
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
def assembleRemotes(client: Client[IO]): Remote = {
  val regularNode                = bareRegularNode(client)
  val fallbackedMevProtectedNode = fallbackWhenMevIsDown(mevProtectedNode(client), regularNode)
  switchOnMevForSendTx(fallbackedMevProtectedNode, regularNode)
}

// Boilerplate that creates a server that proxies requests to the remotes

def serve(routes: HttpRoutes[IO], port: Int): ResourceIO[Server] = {
  EmberServerBuilder
    .default[IO]
    .withHost(host"0.0.0.0")
    .withPort(Port.fromInt(port).get)
    .withHttpApp(Router("/" -> routes).orNotFound)
    .build
}

def httpApp(proxy: Remote): HttpRoutes[IO] = {
  val proxified = Frontend.adapt(proxy)
  HttpRoutes.of[IO] { case req @ POST -> Root =>
    proxified(req)
  }
}

def createEmberClient: Resource[IO, Client[IO]] = EmberClientBuilder.default[IO].build

def run: IO[Unit] = {
  val proxyServer = for {
    client <- createEmberClient
    proxy   = assembleRemotes(client)
    server <- serve(httpApp(proxy), 8083)
  } yield server
  proxyServer.useForever
}

run.unsafeRunSync()
