package ledger.jrpcproxy

//> using files src/main/scala
//> using dep org.http4s::http4s-core:0.23.28
//> using dep org.http4s::http4s-client:0.23.28
//> using dep org.http4s::http4s-server:0.23.28
//> using dep org.http4s::http4s-dsl:0.23.28
//> using dep org.http4s::http4s-circe:0.23.28
//> using dep io.chrisdavenport::circuit:0.5.1
//> using dep org.http4s::http4s-ember-client:0.23.28
//> using dep org.http4s::http4s-ember-server:0.23.28
//> using dep io.circe::circe-literal:0.14.10

import cats.data.EitherT
import cats.effect.IO
import cats.effect.IOApp
import cats.effect.Resource
import cats.effect.ResourceIO
import cats.syntax.all.*
import com.comcast.ip4s.Port
import com.comcast.ip4s.host
import lobster.*
import lobster.circuitbreaker.CircuitBreakerRemote
import lobster.http4s.Frontend
import lobster.http4s.Http4sError
import lobster.http4s.Http4sRemote
import org.http4s.HttpRoutes
import org.http4s.Request
import org.http4s.Response
import org.http4s.Status
import org.http4s.Uri
import org.http4s.client.Client
import org.http4s.dsl.io.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Router
import org.http4s.server.Server
import org.http4s.syntax.all.*

import scala.concurrent.duration.*

def serve(routes: HttpRoutes[IO], port: Int): ResourceIO[Server] = {
  EmberServerBuilder
    .default[IO]
    .withHost(host"0.0.0.0")
    .withPort(Port.fromInt(port).get)
    .withHttpApp(Router("/" -> routes).orNotFound)
    .build
}

def notFoundRoute: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
  IO.pure(Response[IO](status = Status.NotFound).withEntity("🙄 Always not found"))
}

def internalServerErrorRoute: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
  IO.pure(Response[IO](status = Status.InternalServerError).withEntity("🤯 Always internal server error"))
}

object DemoServer extends IOApp.Simple {

  def createEmberClient: Resource[IO, Client[IO]] = EmberClientBuilder.default[IO].build

  def is500(response: HttpResponse): Boolean = response match {
    case Http4sError(originalResponse) => originalResponse.status == Status.InternalServerError
    case _ => false
  }

  def httpApp(proxy: Remote): HttpRoutes[IO] = {
    val proxified = Frontend.adapt(proxy)
    HttpRoutes.of[IO] { case req @ POST -> Root =>
      proxified(req)
    }
  }

  def run: IO[Unit] = {

    val proxyServer = for {
      client       <- createEmberClient
      stagingNode   = Http4sRemote.builder.withAuthToken("ekxBLWNOTkNQdnhRR3p5eTJEQmo6eDMuQVlzb0pVLk4hd2FMTkpqcmY=")(client, uri"https://atlas.ovh.stg.ldg-tech.com/nodes/btc")
      publicRemote  = Http4sRemote.builder(client, uri"https://bitcoin-rpc.publicnode.com")
      failing404 = Http4sRemote.builder(client, uri"http://localhost:8404")
      failing500 = Http4sRemote.builder(client, uri"http://localhost:8500")
      cbConfig = CircuitBreakerRemote.Config.default.copy(maxFailures = 2, resetTimeout = 1.minute, onClosed = IO.println("󱃙"), onOpen = IO.println("󰺟"))

      remotes      <- List(failing404, failing500, stagingNode, publicRemote).map(CircuitBreakerRemote.build(_, is500, cbConfig)).sequence.toResource
      proxy        <- LoadBalancer.roundRobin(remotes).toResource
      server       <- serve(httpApp(proxy), 8081)
    } yield server
    val fakeNodes = IO.both(serve(notFoundRoute, 8404).useForever, serve(internalServerErrorRoute, 8500).useForever)
    IO.both(proxyServer.useForever, fakeNodes).void
  }
}
