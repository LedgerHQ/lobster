package lobster

import cats.effect.IO
import cats.effect.Resource
import lobster.circuitbreaker.CircuitBreakerRemote
import lobster.config.DecodingFailure
import lobster.config.Sexpr
import lobster.config.SexprDecoder

import scala.concurrent.duration.FiniteDuration
import scala.concurrent.duration.*

given SexprDecoder[FiniteDuration] = new SexprDecoder[FiniteDuration]:
  override def decode(sexpr: Sexpr): Either[DecodingFailure, FiniteDuration] = 
    summon[SexprDecoder[Int]].decode(sexpr).map(_.seconds)

enum RemoteDesc derives SexprDecoder:
  case Endpoint(uri: String, authToken: String)
  case CircuitBreaker(guarded: RemoteDesc,  maxFailures: Int,
                      resetTimeout: FiniteDuration,
                      maxResetTimeout: FiniteDuration)
  case LoadBalancer(remotes: List[(RemoteDesc, Int)])
  case FallBack(primary: RemoteDesc, fallback: RemoteDesc)
  case Switch(remotes: List[(String, RemoteDesc)], default: RemoteDesc)

trait RemoteInterpreter:
  type Env = Map[RemoteDesc, Remote]
  def run(desc: RemoteDesc, env: Env): Resource[IO, (Remote, Env)]
  def run(desc: RemoteDesc): Resource[IO, Remote] = run(desc, Map.empty).map(_._1)
