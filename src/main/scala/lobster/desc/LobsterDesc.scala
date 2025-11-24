package lobster.desc

import com.comcast.ip4s.*
import lobster.ParserMode
import lobster.Telemetry

final case class LobsterDesc(
    remoteDesc: RemoteDesc,
    host: Host = host"0.0.0.0",
    port: Port = port"8082",
    adminHost: Host = host"0.0.0.0",
    adminPort: Port = port"18082",
    minimumLogLevel: scribe.Level = scribe.Level.Info,
    telemetryEnabled: Telemetry.Enabled = Telemetry.Enabled.Yes,
    parsing: ParserMode = ParserMode.Strict
)

final case class FlatLobsterDesc(
    remote: TopologyDesc,
    host: Host = host"0.0.0.0",
    port: Port = port"8082",
    adminHost: Host = host"0.0.0.0",
    adminPort: Port = port"18082",
    log: scribe.Level = scribe.Level.Info,
    telemetry: Telemetry.Enabled = Telemetry.Enabled.Yes,
    parsing: ParserMode = ParserMode.Strict
)
