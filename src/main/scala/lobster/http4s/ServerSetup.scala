package lobster.http4s

import cats.MonadThrow
import cats.data.Kleisli
import cats.syntax.all.*
import cats.effect
import cats.effect.*
import cats.effect.IO
import cats.effect.ResourceIO
import com.comcast.ip4s.Port
import com.comcast.ip4s.host
import lobster.*
import lobster.Remote
import lobster.logger.lobsterLogger
import org.http4s.*
import org.http4s.dsl.io.*
import org.http4s.ember.client.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.*
import org.http4s.server.middleware.ErrorHandling
import org.http4s.syntax.all.*
import org.typelevel.log4cats.extras.LogLevel
import org.typelevel.log4cats.extras.LogMessage
import org.typelevel.log4cats.extras.LogMessage

import scala.util.chaining.*

object ServerSetup {
  def run(remoteR: ResourceIO[Remote]): Unit =
    val program = new IOApp.Simple:
      override def run: IO[Unit] =
        (for
          remote <- remoteR
          server <- serve(httpApp(remote), 8082)
        yield server).useForever
    program.main(Array.empty)

  def run(desc: RemoteDesc): Unit =
    val program = new effect.IOApp.Simple:
      override def run: IO[Unit] =
        (for
          client <- EmberClientBuilder.default[IO].build
          remote <- http4sInterpreter(client).run(desc)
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
    val proxified = Frontend.adapt(using proxy)
    HttpRoutes.of[IO] {
      case req @ POST -> Root    => proxified(req)
      case GET -> Root / "ready" => Ok("OK")
    }
  }
}
