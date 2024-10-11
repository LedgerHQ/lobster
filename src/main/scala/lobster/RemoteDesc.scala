package lobster

import cats.effect.IO
import cats.effect.Resource
import lobster.circuitbreaker.CircuitBreakerRemote

enum RemoteDesc:
  case Endpoint(uri: String, authToken: Option[String])
  case CircuitBreaker(guarded: RemoteDesc, config: CircuitBreakerRemote.Config)
  case LoadBalancer(remotes: List[(RemoteDesc, Int)])
  case FallBack(primary: RemoteDesc, fallback: RemoteDesc)
  case Switch(remotes: List[(String, RemoteDesc)], default: RemoteDesc)

trait RemoteInterpreter:
  type Env = Map[RemoteDesc, Remote]
  def run(desc: RemoteDesc, env: Env): Resource[IO, (Remote, Env)]
  def run(desc: RemoteDesc): Resource[IO, Remote] = run(desc, Map.empty).map(_._1)

//def memoized(interpreter: RemoteInterpreter): RemoteInterpreter =
//  val cache = scala.collection.mutable.Map.empty[RemoteDesc, Resource[IO, Remote]]
//  new RemoteInterpreter:
//    override def run(desc: RemoteDesc): Resource[IO, Remote] =
//      cache.getOrElse(desc, interpreter.run(desc))
