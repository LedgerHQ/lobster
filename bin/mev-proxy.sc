//> using jar "./lobster-uber.jar"
//> using dep "org.http4s::http4s-ember-server::0.23.28"
//> using dep "org.http4s::http4s-ember-client::0.23.28"
import cats.effect.*
import com.comcast.ip4s.Port
import lobster.*
import lobster.circuitbreaker.*
import lobster.http4s.*
import org.http4s.*
import org.http4s.client.Client
import org.http4s.dsl.io.*
import org.http4s.server.*
import org.http4s.syntax.all.*
import cats.syntax.all.*
import scala.concurrent.duration.*
import org.http4s.ember.client.*
import org.http4s.ember.server.*
import org.http4s.syntax.all.*
import com.comcast.ip4s.host

def serve(routes: HttpRoutes[IO], port: Int): ResourceIO[Server] = {
  EmberServerBuilder
    .default[IO]
    .withHost(host"0.0.0.0")
    .withPort(Port.fromInt(port).get)
    .withHttpApp(Router("/" -> routes).orNotFound)
    .build
}

def createEmberClient: Resource[IO, Client[IO]] = EmberClientBuilder.default[IO].build

def is500(response: HttpResponse): Boolean = response match {
  case Http4sError(originalResponse) => originalResponse.status == Status.InternalServerError
  case _ => false
}

def httpApp(proxy: Remote): HttpRoutes[IO] = {
  val proxified = Frontend.adapt(proxy)
  HttpRoutes.of[IO] { case req@POST -> Root =>
    proxified(req)
  }
}

val token = sys.env("STG_BTC_NODE_TOKEN")

def run: IO[Unit] = {
  val proxyServer = for {
    client <- createEmberClient
    stagingNode = Http4sRemote.builder.withAuthToken(token)(
      client,
      uri"https://atlas.ovh.stg.ldg-tech.com/nodes/btc"
    )
    publicRemote = Http4sRemote.builder(client, uri"https://bitcoin-rpc.publicnode.com")
    cbConfig = CircuitBreakerRemote.Config.default.copy(
      maxFailures = 2,
      resetTimeout = 1.minute,
      onClosed = IO.println("󱃙"),
      onOpen = IO.println("󰺟")
    )
    remotes <- List(stagingNode, publicRemote)
      .map(CircuitBreakerRemote.build(_, is500, cbConfig))
      .sequence
      .toResource
    proxy  <- LoadBalancer.roundRobin(remotes).toResource
    server <- serve(httpApp(proxy), 8082)
  } yield server
  proxyServer.useForever
}

import cats.effect.unsafe.implicits.global
run.unsafeRunSync()