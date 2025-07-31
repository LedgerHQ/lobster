package lobster

import cats.effect.IO
import com.comcast.ip4s.*
import org.http4s.HttpApp

object Lobster:

  def initializeLogging(minimumLogLevel: scribe.Level): IO[Unit] =
    IO.delay {
      scribe.Logger.root
        .clearHandlers()
        .clearModifiers()
        .withHandler(
          formatter = scribe.format.Formatter.compact,
          minimumLevel = Some(minimumLogLevel)
        )
        .replace()
    }

  def of(
      desc: RemoteDesc,
      host: Host = host"0.0.0.0",
      port: Port = port"8082",
      adminHost: Host = host"0.0.0.0",
      adminPort: Port = port"18082",
      minimumLogLevel: scribe.Level = scribe.Level.Info,
      telemetryEnabled: Telemetry.Enabled = Telemetry.Enabled.Yes,
      defaultRedirect: Option[DefaultRedirect] = None
  ): IO[Unit] =
    (for {
      _      <- initializeLogging(minimumLogLevel).toResource
      meter  <- Telemetry.initialize(telemetryEnabled)
      client <- LobsterClient.of
      default = defaultRedirect.fold(HttpApp.notFound[IO])(DefaultRedirect.httpApp(client, _))
      remote <- Interpreter(meter, client).runA(desc)
      _      <- LobsterServer.entrypoint(host, port, remote, default)
      _      <- LobsterServer.admin(adminHost, adminPort, remote)
    } yield ()).useForever
