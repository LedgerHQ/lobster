package lobster

import cats.data.StateT
import cats.effect.IO
import cats.effect.Resource
import cats.effect.ResourceIO
import scala.concurrent.duration.*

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

enum HealthCheckDesc:
  case AlwaysEnabled
  case AlwaysDisabled
  case Periodic(action: HealthCheckActionDesc, period: FiniteDuration)

enum HealthCheckActionDesc:
  case CheckHttp(path: String)
  case CheckJrpc(request: WireRequest)

type Env    = Map[RemoteDesc, Remote]
type Eff[A] = StateT[ResourceIO, Env, A]

object Eff {
  def fromIO[A](a: IO[A]): Eff[A]                 = StateT.liftF[ResourceIO, Env, A](a.toResource)
  def fromResourceIO[A](a: ResourceIO[A]): Eff[A] = StateT.liftF[ResourceIO, Env, A](a)
}

trait RemoteInterpreter:

  def run(desc: RemoteDesc): Eff[Remote]
  def runA(desc: RemoteDesc): Resource[IO, Remote] = run(desc).runA(Map.empty)
