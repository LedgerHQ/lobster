// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import lobster.RoutingMode
import lobster.RpcMethod
import lobster.SwitchHealthMode
import lobster.Version
import scala.concurrent.duration.FiniteDuration

case class WeightedRemote(remote: RemoteDesc, weight: Int)
case class SwitchBranch(name: RpcMethod, remote: RemoteDesc)
case class QueryParamBranch(value: String, remote: RemoteDesc)

sealed trait RemoteDesc

object RemoteDesc:

  case class Ref(name: String) extends RemoteDesc

  sealed trait Value extends RemoteDesc

  case class HttpEndpoint(
      name: String,
      uri: String,
      path: String = "",
      authToken: String = "",
      healthDesc: HealthCheckDesc = HealthCheckDesc.AlwaysEnabled,
      version: Version = Version.V2,
      ignoreInvalidCert: Boolean = false,
      timeout: Option[FiniteDuration] = None
  ) extends Value

  // WS-transport leaf (uri scheme ws/wss), mirroring the CUE `#WsEndpoint`. The TOML
  // decoder picks Endpoint vs WsEndpoint by URI scheme (both carry `type = "Endpoint"`).
  // `batchCompatible = false` explodes an incoming batch into single requests (§3.6).
  case class WsEndpoint(
      name: String,
      uri: String,
      authToken: String = "",
      healthDesc: HealthCheckDesc = HealthCheckDesc.AlwaysEnabled,
      ignoreInvalidCert: Boolean = false,
      timeout: Option[FiniteDuration] = None,
      batchCompatible: Boolean = true
  ) extends Value

  case class LoadBalancer(remotes: List[WeightedRemote]) extends Value

  case class FallBack(primary: RemoteDesc, fallback: RemoteDesc) extends Value

  case class Failover(primary: RemoteDesc, fallback: RemoteDesc) extends Value

  case class Switch(
      remotes: List[SwitchBranch],
      default: RemoteDesc,
      healthMode: SwitchHealthMode = SwitchHealthMode.AlwaysEnabled,
      routing: RoutingMode = RoutingMode.Exact
  ) extends Value

  case class QueryParamSwitch(
      key: String,
      remotes: List[QueryParamBranch],
      default: RemoteDesc,
      healthMode: SwitchHealthMode = SwitchHealthMode.AlwaysEnabled
  ) extends Value

  case class Rewrite(remote: RemoteDesc, mapping: Map[RpcMethod, RpcMethod]) extends Value
  case class Instrumented(remote: RemoteDesc, name: String)                  extends Value
  case class Cache(remote: RemoteDesc, ttl: FiniteDuration)                  extends Value

  case class Backpressure(remote: RemoteDesc, strategy: BackpressureStrategyDesc) extends Value
