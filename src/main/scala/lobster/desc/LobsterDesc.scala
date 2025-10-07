package lobster.desc

import com.comcast.ip4s.*
import lobster.{ParsingRequest, Telemetry}

final case class LobsterDesc(
    remoteDesc: RemoteDesc,
    host: Host = host"0.0.0.0",
    port: Port = port"8082",
    adminHost: Host = host"0.0.0.0",
    adminPort: Port = port"18082",
    minimumLogLevel: scribe.Level = scribe.Level.Info,
    telemetryEnabled: Telemetry.Enabled = Telemetry.Enabled.Yes,
    parsingRequest: ParsingRequest = ParsingRequest.Strict
)

final case class FlatLobsterDesc(
    remote: TopologyDesc,
    host: Host = host"0.0.0.0",
    port: Port = port"8082",
    adminHost: Host = host"0.0.0.0",
    adminPort: Port = port"18082",
    log: scribe.Level = scribe.Level.Info,
    telemetry: Telemetry.Enabled = Telemetry.Enabled.Yes,
    parsing: ParsingRequest = ParsingRequest.Strict
):
  def toLobsterDesc: Either[TopologyCompiler.CompileError, LobsterDesc] =
    TopologyCompiler.compile(remote).map { desc =>
      LobsterDesc(
        remoteDesc = desc,
        host = host,
        port = port,
        adminHost = adminHost,
        adminPort = adminPort,
        minimumLogLevel = log,
        telemetryEnabled = telemetry,
        parsingRequest = parsing
      )
    }
