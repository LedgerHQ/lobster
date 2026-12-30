// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import com.comcast.ip4s.*
import lobster.ParserMode
import lobster.ResponseBufferLimit
import lobster.Telemetry

final case class LobsterDesc(
    remote: TopologyDesc,
    host: Host = host"0.0.0.0",
    port: Port = port"8082",
    adminHost: Host = host"0.0.0.0",
    adminPort: Port = port"18082",
    log: scribe.Level = scribe.Level.Info,
    telemetry: Telemetry.Enabled = Telemetry.Enabled.Yes,
    telemetryServiceName: Option[String] = None, // Only used for load testing
    parsing: ParserMode = ParserMode.Strict,
    tempFfPreserveRequestIdType: Boolean = true,
    cache: CacheDesc = CacheDesc(maxBytes = 64L * 1024L * 1024L), // 64 MiB default
    maxIncomingBatchSize: Int = 1000,
    maxResponseBufferBytes: ResponseBufferLimit = ResponseBufferLimit.default,
    userAgents: List[UserAgentDesc] = Nil,
    sampler: Option[SamplerDesc] = None
)
