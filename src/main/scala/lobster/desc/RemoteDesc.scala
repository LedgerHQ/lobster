// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import lobster.FailoverHealthMode
import lobster.MethodFilterMode
import lobster.RoutingMode
import lobster.RpcMethod
import lobster.SwitchHealthMode
import lobster.Version
import scala.concurrent.duration.*

case class WeightedRemote(remote: RemoteDesc, weight: Int)
case class SwitchBranch(name: RpcMethod, remote: RemoteDesc)
case class QueryParamBranch(value: String, remote: RemoteDesc)
case class ParamBranch(value: String, remote: RemoteDesc)

sealed trait RemoteDesc:

  /**
   * Remotes declared directly inside this one. A `Ref` has none: its target is declared elsewhere.
   */
  def children: List[RemoteDesc] = this match
    case _: RemoteDesc.Ref | _: RemoteDesc.HttpEndpoint | _: RemoteDesc.WsEndpoint | _: RemoteDesc.Postgresql |
        RemoteDesc.Deny =>
      Nil
    case RemoteDesc.LoadBalancer(s: LoadBalancerStrategyDesc.WeightedRoundRobin) => s.remotes.map(_.remote)
    case RemoteDesc.LoadBalancer(s: LoadBalancerStrategyDesc.PeakEwma)           => s.remotes
    case d: RemoteDesc.FallBack                                                  => List(d.primary, d.fallback)
    case d: RemoteDesc.Failover                                                  => List(d.primary, d.fallback)
    case d: RemoteDesc.Switch                                                    => d.default :: d.remotes.map(_.remote)
    case d: RemoteDesc.QueryParamSwitch                                          => d.default :: d.remotes.map(_.remote)
    case d: RemoteDesc.ParamSwitch                                               => d.default :: d.remotes.map(_.remote)
    case d: RemoteDesc.Rewrite                                                   => List(d.remote)
    case d: RemoteDesc.Instrumented                                              => List(d.remote)
    case d: RemoteDesc.Cache                                                     => d.remote :: d.store.toList
    case d: RemoteDesc.Backpressure                                              => List(d.remote)
    case d: RemoteDesc.OutlierDetection                                          => List(d.remote)
    case d: RemoteDesc.MethodFilter                                              => List(d.remote)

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
      timeout: Option[FiniteDuration] = None,
      retries: Int = 2
  ) extends Value

  case class WsEndpoint(
      name: String,
      uri: String,
      authToken: String = "",
      healthDesc: HealthCheckDesc = HealthCheckDesc.AlwaysEnabled,
      ignoreInvalidCert: Boolean = false,
      timeout: Option[FiniteDuration] = None
  ) extends Value

  case class LoadBalancer(strategy: LoadBalancerStrategyDesc) extends Value

  object LoadBalancer:
    def apply(remotes: List[WeightedRemote]): LoadBalancer =
      LoadBalancer(LoadBalancerStrategyDesc.WeightedRoundRobin(remotes))

  case class FallBack(primary: RemoteDesc, fallback: RemoteDesc) extends Value

  case class Failover(
      primary: RemoteDesc,
      fallback: RemoteDesc,
      mode: FailoverHealthMode = FailoverHealthMode.All,
      nonFailoverErrorCodes: List[Int] = Nil,
      failoverOnEmptyResult: Boolean = true
  ) extends Value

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

  case class ParamSwitch(
      path: String,
      remotes: List[ParamBranch],
      default: RemoteDesc,
      healthMode: SwitchHealthMode = SwitchHealthMode.AlwaysEnabled
  ) extends Value

  case class Rewrite(remote: RemoteDesc, mapping: Map[RpcMethod, RpcMethod]) extends Value
  case class Instrumented(remote: RemoteDesc, name: String)                  extends Value

  // Without `store`, responses stay in the memory of the process.
  case class Cache(remote: RemoteDesc, ttl: FiniteDuration, name: String, store: Option[RemoteDesc] = None)
      extends Value

  /**
   * Keeps and reads the responses of the `Cache` remotes that have it as `store`. `network` names the chain, such as
   * `evm:1`: it separates the instances that share a table. Without a password in `connectionUri`, `PGPASSWORD` is
   * used. Without `maxBytes`, only the `ttl` of the `Cache` limits the table.
   */
  case class Postgresql(
      name: String,
      connectionUri: PostgresUri,
      network: String,
      table: String = "lobster_cache",
      minConns: Int = 4,
      maxConns: Int = 32,
      maxBytes: Option[Long] = None,
      initTimeout: FiniteDuration = 5.seconds,
      getTimeout: FiniteDuration = 1.second,
      setTimeout: FiniteDuration = 2.seconds
  ) extends Value

  case class Backpressure(remote: RemoteDesc, strategy: BackpressureStrategyDesc, name: String) extends Value

  case class OutlierDetection(
      remote: RemoteDesc,
      consecutiveFailures: Int = 5,
      baseEjectionTime: FiniteDuration = 30.seconds,
      maxEjectionTime: FiniteDuration = 5.minutes,
      nonErrorHttpStatusCodes: List[Int] = Nil,
      jrpcErrorCodes: List[Int] = Nil
  ) extends Value

  // Rejects every method; the default of a `Switch` that allows only its branches.
  case object Deny extends Value

  // `Allow`: only the methods that match a pattern go to `remote`; `Deny`: those methods do not.
  case class MethodFilter(remote: RemoteDesc, mode: MethodFilterMode, methods: List[String]) extends Value
