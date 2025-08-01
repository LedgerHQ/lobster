package lobster.desc

import com.comcast.ip4s.*
import lobster.Telemetry

final case class LobsterDesc(
    remoteDesc: RemoteDesc,
    host: Host = host"0.0.0.0",
    port: Port = port"8082",
    adminHost: Host = host"0.0.0.0",
    adminPort: Port = port"18082",
    minimumLogLevel: scribe.Level = scribe.Level.Info,
    telemetryEnabled: Telemetry.Enabled = Telemetry.Enabled.Yes
)
