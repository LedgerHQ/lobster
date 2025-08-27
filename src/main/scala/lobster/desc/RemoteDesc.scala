package lobster.desc

import lobster.JrpcResponseFilter
import lobster.Version
import scala.util.boundary

enum RemoteDesc:
  case Endpoint(
      name: String,
      uri: String,
      path: Option[String],
      authToken: Option[String],
      healthDesc: HealthCheckDesc,
      version: Version,
      ignoreInvalidCert: Boolean = false
  )
  case LoadBalancer(remotes: List[(RemoteDesc, Int)])
  case FallBack(primary: RemoteDesc, fallback: RemoteDesc)
  case JrpcFailover(primary: RemoteDesc, fallback: RemoteDesc, filter: JrpcResponseFilter)
  case Switch(remotes: List[(String, RemoteDesc)], default: RemoteDesc)
  case Rewrite(remote: RemoteDesc, mapping: Map[String, String])

enum FlatRemoteDesc:
  case Ref(name: String)
  case Endpoint(
      name: String,
      uri: String,
      path: Option[String],
      authToken: Option[String],
      healthDesc: HealthCheckDesc,
      version: Version,
      ignoreInvalidCert: Boolean = false
  )
  case LoadBalancer(remotes: List[(FlatRemoteDesc, Int)])
  case FallBack(primary: FlatRemoteDesc, fallback: FlatRemoteDesc)
  case JrpcFailover(primary: FlatRemoteDesc, fallback: FlatRemoteDesc, filter: JrpcResponseFilter)
  case Switch(remotes: List[(String, FlatRemoteDesc)], default: FlatRemoteDesc)
  case Rewrite(remote: FlatRemoteDesc, mapping: Map[String, String])

case class TopologyDesc(refs: Map[String, FlatRemoteDesc], root: FlatRemoteDesc)

object TopologyCompiler:

  enum CompileError:
    case UndefinedReference(name: String)

  type Result = Either[CompileError, RemoteDesc]

  // Introduce a compile scope
  inline def scope(inline thunk: boundary.Label[Result] ?=> Result): Result =
    boundary[Result](thunk)

  // helper to break a compile error
  extension (inline either: Result)
    inline def ?(using inline label: boundary.Label[Result]): RemoteDesc =
      either match
        case Right(value) => value
        case Left(err)    => boundary.break(Left(err))

  def compile(topology: TopologyDesc): Result =

    val env = scala.collection.mutable.Map.empty[String, RemoteDesc]

    def go(desc: FlatRemoteDesc): Result = scope:
      val compiled = desc match
        case remote: FlatRemoteDesc.Ref =>
          env.get(remote.name) match
            case Some(value) => value
            case None        => Left(CompileError.UndefinedReference(remote.name)).?

        case remote: FlatRemoteDesc.Endpoint =>
          RemoteDesc.Endpoint.apply.tupled(Tuple.fromProductTyped(remote))

        case remote: FlatRemoteDesc.LoadBalancer =>
          RemoteDesc.LoadBalancer(remote.remotes.map((r, w) => (go(r).?, w)))

        case remote: FlatRemoteDesc.FallBack =>
          RemoteDesc.FallBack(go(remote.primary).?, go(remote.fallback).?)

        case remote: FlatRemoteDesc.JrpcFailover =>
          RemoteDesc.JrpcFailover(go(remote.primary).?, go(remote.fallback).?, remote.filter)

        case remote: FlatRemoteDesc.Switch =>
          RemoteDesc.Switch(remote.remotes.map((n, r) => (n, go(r).?)), go(remote.default).?)

        case remote: FlatRemoteDesc.Rewrite =>
          RemoteDesc.Rewrite(go(remote.remote).?, remote.mapping)

      Right(compiled)

    scope:
      topology.refs.foreach: (name, desc) =>
        env(name) = go(desc).?

      go(topology.root)
