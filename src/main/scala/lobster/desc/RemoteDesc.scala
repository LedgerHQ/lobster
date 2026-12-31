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
  def name: String

  /**
   * Remotes declared directly inside this one. A `Ref` has none: its target is declared elsewhere.
   */
  def children: List[RemoteDesc] = this match
    case _: RemoteDesc.Ref | _: RemoteDesc.HttpEndpoint | _: RemoteDesc.WsEndpoint | _: RemoteDesc.Deny => Nil
    case RemoteDesc.LoadBalancer(_, s: LoadBalancerStrategyDesc.WeightedRoundRobin) => s.remotes.map(_.remote)
    case RemoteDesc.LoadBalancer(_, s: LoadBalancerStrategyDesc.PeakEwma)           => s.remotes
    case d: RemoteDesc.FallBack                                                     => List(d.primary, d.fallback)
    case d: RemoteDesc.Mirror                                                       => List(d.primary, d.shadow)
    case d: RemoteDesc.Failover                                                     => List(d.primary, d.fallback)
    case d: RemoteDesc.Switch           => d.default :: d.remotes.map(_.remote)
    case d: RemoteDesc.QueryParamSwitch => d.default :: d.remotes.map(_.remote)
    case d: RemoteDesc.ParamSwitch      => d.default :: d.remotes.map(_.remote)
    case d: RemoteDesc.Rewrite          => List(d.remote)
    case d: RemoteDesc.Instrumented     => List(d.remote)
    case d: RemoteDesc.Cache            => List(d.remote)
    case d: RemoteDesc.Backpressure     => List(d.remote)
    case d: RemoteDesc.OutlierDetection => List(d.remote)
    case d: RemoteDesc.MethodFilter     => List(d.remote)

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

  case class LoadBalancer(name: String, strategy: LoadBalancerStrategyDesc) extends Value

  object LoadBalancer:
    def apply(name: String, remotes: List[WeightedRemote]): LoadBalancer =
      LoadBalancer(name, LoadBalancerStrategyDesc.WeightedRoundRobin(remotes))

  case class FallBack(name: String, primary: RemoteDesc, fallback: RemoteDesc) extends Value

  case class Mirror(
      name: String,
      primary: RemoteDesc,
      shadow: RemoteDesc,
      maxConcurrent: Int = 64,
      timeout: FiniteDuration = 30.seconds
  ) extends Value

  case class Failover(
      name: String,
      primary: RemoteDesc,
      fallback: RemoteDesc,
      mode: FailoverHealthMode = FailoverHealthMode.All,
      nonFailoverErrorCodes: List[Int] = Nil,
      failoverOnEmptyResult: Boolean = true
  ) extends Value

  case class Switch(
      name: String,
      remotes: List[SwitchBranch],
      default: RemoteDesc,
      healthMode: SwitchHealthMode = SwitchHealthMode.AlwaysEnabled,
      routing: RoutingMode = RoutingMode.Exact
  ) extends Value

  case class QueryParamSwitch(
      name: String,
      key: String,
      remotes: List[QueryParamBranch],
      default: RemoteDesc,
      healthMode: SwitchHealthMode = SwitchHealthMode.AlwaysEnabled
  ) extends Value

  case class ParamSwitch(
      name: String,
      path: String,
      remotes: List[ParamBranch],
      default: RemoteDesc,
      healthMode: SwitchHealthMode = SwitchHealthMode.AlwaysEnabled
  ) extends Value

  case class Rewrite(name: String, remote: RemoteDesc, mapping: Map[RpcMethod, RpcMethod]) extends Value
  case class Instrumented(remote: RemoteDesc, name: String)                                extends Value
  case class Cache(remote: RemoteDesc, ttl: FiniteDuration, name: String, store: String)   extends Value

  object Cache:
    def validateTtl(ttl: FiniteDuration): Either[String, Unit] =
      Either.cond(ttl == Duration.Zero || ttl >= 1.millis, (), "Cache ttl must be zero or at least 1ms")

  case class Backpressure(remote: RemoteDesc, strategy: BackpressureStrategyDesc, name: String) extends Value

  case class OutlierDetection(
      name: String,
      remote: RemoteDesc,
      consecutiveFailures: Int = 5,
      baseEjectionTime: FiniteDuration = 30.seconds,
      maxEjectionTime: FiniteDuration = 5.minutes,
      nonErrorHttpStatusCodes: List[Int] = Nil,
      jrpcErrorCodes: List[Int] = Nil
  ) extends Value

  // Rejects every method; the default of a `Switch` that allows only its branches.
  case class Deny(name: String) extends Value

  // `Allow`: only the methods that match a pattern go to `remote`; `Deny`: those methods do not.
  case class MethodFilter(name: String, remote: RemoteDesc, mode: MethodFilterMode, methods: List[String]) extends Value
