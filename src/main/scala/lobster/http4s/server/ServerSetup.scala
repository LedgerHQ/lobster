package lobster.http4s.server

import cats.effect
import cats.effect.*
import com.comcast.ip4s.*
import lobster.*
import lobster.events.EventBus
import lobster.http4s.http4sInterpreter
import org.http4s.*
import org.http4s.dsl.io.*
import org.http4s.ember.client.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.*
import org.http4s.syntax.all.*

object ServerSetup {

  /**
   * Run a server with a Remote resource
   * @param remoteR
   */
  def run(remoteR: ResourceIO[Remote]): Unit =
    val program = new IOApp.Simple:
      override def run: IO[Unit] =
        (for
          remote <- remoteR
          server <- serve(httpApp(remote), 8082)
        yield server).useForever
    program.main(Array.empty)

  /**
   * Run a server with a remote description
   * @param desc
   */
  def run(desc: RemoteDesc): Unit =
    val program = new effect.IOApp.Simple:
      override def run: IO[Unit] =
        (for
          client <- EmberClientBuilder.default[IO].build
          remote <- http4sInterpreter(client, EventBus.noopPublish).runA(desc)
          server <- ServerSetup.serve(ServerSetup.httpApp(remote), 8082)
        yield server).useForever
    program.main(Array.empty)

  def serve(routes: HttpRoutes[IO], port: Int): ResourceIO[Server] = {
    EmberServerBuilder
      .default[IO]
      .withHost(host"0.0.0.0")
      .withPort(Port.fromInt(port).get)
      .withHttpApp(Router("/" -> routes).orNotFound)
      .build
  }

  def httpApp(proxy: Remote): HttpRoutes[IO] = {
    val proxified = Adapter.adapt(using proxy)
    HttpRoutes.of[IO] {
      case req @ POST -> Root    => proxified(req)
      case GET -> Root / "ready" => Ok("OK")
    }
  }
}
