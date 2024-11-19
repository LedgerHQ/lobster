package lobster

import cats.effect.IO
import cats.effect.Resource
import scala.concurrent.duration.*
import scala.concurrent.duration.FiniteDuration

enum RemoteDesc:
  case Endpoint(uri: String, authToken: String)
  case CircuitBreaker(
      guarded: RemoteDesc,
      maxFailures: Int,
      resetTimeout: FiniteDuration,
      maxResetTimeout: FiniteDuration
  )
  case LoadBalancer(remotes: List[(RemoteDesc, Int)])
  case FallBack(primary: RemoteDesc, fallback: RemoteDesc)
  case Switch(remotes: List[(String, RemoteDesc)], default: RemoteDesc)

trait RemoteInterpreter:
  type Env = Map[RemoteDesc, Remote]
  def run(desc: RemoteDesc, env: Env): Resource[IO, (Remote, Env)]
  def run(desc: RemoteDesc): Resource[IO, Remote] = run(desc, Map.empty).map(_._1)
