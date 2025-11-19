package lobster.desc

import cats.syntax.all.*
import lobster.JrpcResponseFilter
import lobster.Version
import scala.concurrent.duration.FiniteDuration
import scala.util.boundary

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
  case Switch(remotes: List[(String, RemoteDesc)], default: RemoteDesc)
  case Rewrite(remote: RemoteDesc, mapping: Map[String, String])
  case Instrumented(remote: RemoteDesc, name: String)

case class WeightedRemote(remote: FlatRemoteDesc, weight: Int)
case class SwitchBranch(name: String, remote: FlatRemoteDesc)

enum FlatRemoteDesc:
  case Ref(name: String)
  case Endpoint(
      name: String,
      uri: String,
      path: String = "",
      authToken: String = "",
      healthDesc: HealthCheckDesc = HealthCheckDesc.AlwaysEnabled,
      version: Version = Version.V2,
      ignoreInvalidCert: Boolean = false,
      timeout: Option[FiniteDuration] = None
  )
  case LoadBalancer(remotes: List[WeightedRemote])
  case FallBack(primary: FlatRemoteDesc, fallback: FlatRemoteDesc)
  case Failover(primary: FlatRemoteDesc, fallback: FlatRemoteDesc, filter: JrpcResponseFilter)
  case Failover2(primary: FlatRemoteDesc, fallback: FlatRemoteDesc, filter: JrpcResponseFilter)
  case Switch(remotes: List[SwitchBranch], default: FlatRemoteDesc)
  case Rewrite(remote: FlatRemoteDesc, mapping: Map[String, String])
  case Instrumented(remote: FlatRemoteDesc, name: String)

case class FrontendDesc(path: String, remote: RemoteDesc)
case class FlatFrontendDesc(path: String, remote: FlatRemoteDesc)

sealed trait TopologyDesc
object TopologyDesc:
  case class SingleEndpoint(refs: Map[String, FlatRemoteDesc], root: FlatRemoteDesc) extends TopologyDesc
  case class MultipleEndpoints(backends: Map[String, FlatRemoteDesc], frontends: Map[String, FlatFrontendDesc])
      extends TopologyDesc

object TopologyCompiler:

  enum CompileError:
    case UndefinedReference(name: String)

  type Result[A] = Either[CompileError, A]

  // Introduce a compile scope
  inline def scope[A](inline thunk: boundary.Label[Result[A]] ?=> Result[A]): Result[A] =
    boundary[Result[A]](thunk)

  // helper to break a compile error
  extension [A](inline either: Result[A])
    inline def ?(using inline label: boundary.Label[Result[A]]): A =
      either match
        case Right(value) => value
        case Left(err)    => boundary.break(Left(err))

  def compile(topology: TopologyDesc): Result[Map[String, FrontendDesc]] =
    topology match
      case topology: TopologyDesc.SingleEndpoint    => compileSingle(topology)
      case topology: TopologyDesc.MultipleEndpoints => compileMultiple(topology)

  def compileMultiple(topology: TopologyDesc.MultipleEndpoints): Result[Map[String, FrontendDesc]] =
    topology.frontends.toList
      .traverse { (name, frontend) =>
        compileRoot(topology.backends, frontend.remote).map(desc => name -> FrontendDesc(frontend.path, desc))
      }
      .map(_.toMap)

  def compileSingle(topology: TopologyDesc.SingleEndpoint): Result[Map[String, FrontendDesc]] =
    compileRoot(topology.refs, topology.root).map(desc => Map("root" -> FrontendDesc("", desc)))

  def compileRoot(refs: Map[String, FlatRemoteDesc], root: FlatRemoteDesc): Result[RemoteDesc] =

    val env = scala.collection.mutable.Map.empty[String, RemoteDesc]

    def go(desc: FlatRemoteDesc): Result[RemoteDesc] = scope:
      val compiled = desc match
        case remote: FlatRemoteDesc.Ref =>
          env.get(remote.name) match
            case Some(value) => value
            case None        =>
              refs.get(remote.name) match
                case Some(desc) => go(desc).?
                case None       => Left(CompileError.UndefinedReference(remote.name)).?

        case remote: FlatRemoteDesc.Endpoint =>
          RemoteDesc.Endpoint(
            name = remote.name,
            uri = remote.uri,
            path = Option.when(remote.path.nonEmpty)(remote.path),
            authToken = Option.when(remote.authToken.nonEmpty)(remote.authToken),
            healthDesc = remote.healthDesc,
            version = remote.version,
            ignoreInvalidCert = remote.ignoreInvalidCert,
            timeout = remote.timeout
          )

        case remote: FlatRemoteDesc.LoadBalancer =>
          RemoteDesc.LoadBalancer(remote.remotes.map(weighted => (go(weighted.remote).?, weighted.weight)))

        case remote: FlatRemoteDesc.FallBack =>
          RemoteDesc.FallBack(go(remote.primary).?, go(remote.fallback).?)

        case remote: FlatRemoteDesc.Failover =>
          RemoteDesc.Failover(go(remote.primary).?, go(remote.fallback).?, remote.filter)

        case remote: FlatRemoteDesc.Failover2 =>
          RemoteDesc.Failover2(go(remote.primary).?, go(remote.fallback).?, remote.filter)

        case remote: FlatRemoteDesc.Switch =>
          RemoteDesc.Switch(remote.remotes.map(branch => (branch.name, go(branch.remote).?)), go(remote.default).?)

        case remote: FlatRemoteDesc.Rewrite =>
          RemoteDesc.Rewrite(go(remote.remote).?, remote.mapping)

        case remote: FlatRemoteDesc.Instrumented =>
          RemoteDesc.Instrumented(go(remote.remote).?, remote.name)

      Right(compiled)

    scope:
      refs.foreach: (name, desc) =>
        env(name) = go(desc).?

      go(root)
