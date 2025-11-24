package lobster.desc

import lobster.JrpcResponseFilter
import lobster.SwitchHealthMode
import lobster.Version
import scala.concurrent.duration.FiniteDuration

enum RemoteDesc:
  case Endpoint(
      name: String,
      uri: String,
      path: Option[String],
      authToken: Option[String],
      healthDesc: HealthCheckDesc,
      version: Version,
      ignoreInvalidCert: Boolean = false,
      timeout: Option[FiniteDuration] = None
  )
  case LoadBalancer(remotes: List[(RemoteDesc, Int)])
  case FallBack(primary: RemoteDesc, fallback: RemoteDesc)
  case Failover(primary: RemoteDesc, fallback: RemoteDesc, filter: JrpcResponseFilter)
  case Failover2(primary: RemoteDesc, fallback: RemoteDesc, filter: JrpcResponseFilter)
  case Switch(
      remotes: List[(String, RemoteDesc)],
      default: RemoteDesc,
      healthMode: SwitchHealthMode = SwitchHealthMode.AlwaysEnabled
  )
  case Rewrite(remote: RemoteDesc, mapping: Map[String, String])
  case Instrumented(remote: RemoteDesc, name: String)

case class WeightedRemote(remote: FlatRemoteDesc, weight: Int)
case class SwitchBranch(name: String, remote: FlatRemoteDesc)

sealed trait FlatRemoteDesc

object FlatRemoteDesc:

  case class Ref(name: String) extends FlatRemoteDesc

  sealed trait Value extends FlatRemoteDesc

  case class Endpoint(
      name: String,
      uri: String,
      path: String = "",
      authToken: String = "",
      healthDesc: HealthCheckDesc = HealthCheckDesc.AlwaysEnabled,
      version: Version = Version.V2,
      ignoreInvalidCert: Boolean = false,
      timeout: Option[FiniteDuration] = None
  ) extends Value

  case class LoadBalancer(remotes: List[WeightedRemote]) extends Value

  case class FallBack(primary: FlatRemoteDesc, fallback: FlatRemoteDesc) extends Value

  case class Failover(primary: FlatRemoteDesc, fallback: FlatRemoteDesc, filter: JrpcResponseFilter) extends Value

  case class Failover2(primary: FlatRemoteDesc, fallback: FlatRemoteDesc, filter: JrpcResponseFilter) extends Value

  case class Switch(
      remotes: List[SwitchBranch],
      default: FlatRemoteDesc,
      healthMode: SwitchHealthMode = SwitchHealthMode.AlwaysEnabled
  ) extends Value

  case class Rewrite(remote: FlatRemoteDesc, mapping: Map[String, String]) extends Value
  case class Instrumented(remote: FlatRemoteDesc, name: String)            extends Value

case class TopologyDesc(refs: Map[String, FlatRemoteDesc], root: FlatRemoteDesc)
