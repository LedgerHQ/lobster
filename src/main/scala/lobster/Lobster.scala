package lobster

import cats.effect.IO
import com.comcast.ip4s.*

final case class LobsterDesc(
    remoteDesc: RemoteDesc,
    host: Host = host"0.0.0.0",
    port: Port = port"8082",
    adminHost: Host = host"0.0.0.0",
    adminPort: Port = port"18082",
    minimumLogLevel: scribe.Level = scribe.Level.Info,
    telemetryEnabled: Telemetry.Enabled = Telemetry.Enabled.Yes
)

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

  def of(desc: LobsterDesc): IO[Unit] =
    (for {
      _      <- initializeLogging(desc.minimumLogLevel).toResource
      meter  <- Telemetry.initialize(desc.telemetryEnabled)
      remote <- Interpreter(meter).runA(desc.remoteDesc)
      _      <- LobsterServer.entrypoint(desc.host, desc.port, remote)
      _      <- LobsterServer.admin(desc.adminHost, desc.adminPort, remote)
    } yield ()).useForever
