package lobster

import cats.data.StateT
import cats.effect.IO
import cats.effect.Resource
import cats.effect.ResourceIO
import scala.concurrent.duration.*

enum RemoteDesc:
  case Endpoint(uri: String, authToken: String)
  case CircuitBreaker(
      guarded: RemoteDesc,
      maxFailures: Int,
      resetTimeout: FiniteDuration,
      maxResetTimeout: FiniteDuration,
      openWhen: Option[Response => Boolean]
  )
  case LoadBalancer(remotes: List[(RemoteDesc, Int)])
  case FallBack(primary: RemoteDesc, fallback: RemoteDesc)
  case JrpcFailover(primary: RemoteDesc, fallback: RemoteDesc, f: JrpcResponse => Boolean)
  case Switch(remotes: List[(String, RemoteDesc)], default: RemoteDesc)
  case MapRequest(remote: RemoteDesc, f: HttpRequest => HttpRequest)
  case MapResponse(remote: RemoteDesc, f: Response => Response)
  case Tracer(remote: RemoteDesc)
  case HealthCheck(remote: RemoteDesc, method: String, period: FiniteDuration)
  case Rewrite(remote: RemoteDesc, mapping: Map[String, String])

type Env    = Map[RemoteDesc, Remote]
type Eff[A] = StateT[ResourceIO, Env, A]

object Eff {
  def fromIO[A](a: IO[A]): Eff[A]                 = StateT.liftF[ResourceIO, Env, A](a.toResource)
  def fromResourceIO[A](a: ResourceIO[A]): Eff[A] = StateT.liftF[ResourceIO, Env, A](a)
}

trait RemoteInterpreter:

  def run(desc: RemoteDesc): Eff[Remote]
  def runA(desc: RemoteDesc): Resource[IO, Remote] = run(desc).runA(Map.empty)
