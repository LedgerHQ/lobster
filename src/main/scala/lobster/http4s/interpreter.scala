package lobster.http4s

import cats.effect
import cats.effect.*
import cats.effect.IO
import cats.effect.Resource
import lobster.*
import lobster.Fallback
import lobster.LoadBalancer
import lobster.Remote
import lobster.RemoteDesc
import lobster.RemoteInterpreter
import lobster.circuitbreaker.CircuitBreakerRemote
import lobster.events.EventBus
import org.http4s.*
import org.http4s.client.Client
import scala.concurrent.duration.FiniteDuration

def http4sInterpreter(client: Client[IO]): RemoteInterpreter =
  new RemoteInterpreter {
    override def run(desc: RemoteDesc, env: Env): Resource[IO, (Remote, Env)] =
      def fetch(desc: RemoteDesc, env: Env): Resource[IO, (Remote, Env)] =
        env.get(desc).map(remote => Resource.pure((remote, env))).getOrElse {
          run(desc, env).map((remote, env) => (remote, env + (desc -> remote)))
        }

      def fetchAll(remotes: List[RemoteDesc], env: Env): Resource[IO, (List[Remote], Env)] =
        remotes.foldLeft(Resource.pure((List.empty[Remote], env))) { case (acc, desc) =>
          acc.flatMap { (remotes, env) =>
            fetch(desc, env).map { (remote, env) =>
              (remotes :+ remote, env)
            }
          }
        }

      desc match
        case RemoteDesc.Endpoint(uri, authToken) =>
          val builder = authToken match
            case ""   => Http4sRemote.builder
            case auth => Http4sRemote.builder.withAuthToken(auth)
          val remote = builder(client, Uri.unsafeFromString(uri))
          Resource.pure((remote, env + (desc -> remote)))

        case RemoteDesc.CircuitBreaker(
              guardedDesc: RemoteDesc,
              maxFailures: Int,
              resetTimeout: FiniteDuration,
              maxResetTimeout: FiniteDuration
            ) =>
          fetch(guardedDesc, env).flatMap: (r, env) =>
            CircuitBreakerRemote
              .build(
                r,
                CircuitBreakerRemote
                  .Config(resetTimeout = resetTimeout, maxFailures = maxFailures, maxResetTimeout = maxResetTimeout)
              )
              .toResource
              .map(cb => (cb, env + (desc -> cb)))

        case RemoteDesc.LoadBalancer(remotesDesc) =>
          fetchAll(remotesDesc.map(_._1), env).flatMap { (remotes, env) =>
            LoadBalancer(remotes.zip(remotesDesc.map(_._2)).toMap).map(lb => (lb, env + (desc -> lb))).toResource
          }

        case RemoteDesc.FallBack(head, fallback) =>
          fetch(head, env).flatMap { (head, env) =>
            fetch(fallback, env).map { (fallback, env) =>
              (
                Fallback(head, fallback)(using EventBus.noopPublish),
                env + (desc -> Fallback(head, fallback)(using EventBus.noopPublish))
              )
            }
          }

        case RemoteDesc.Switch(remotesDesc, default) =>
          fetchAll(remotesDesc.map(_._2), env).flatMap: (remotes, env) =>
            fetch(default, env).map: (default, env) =>
              val router = remotesDesc.map(_._1).zip(remotes).toMap
              // TODO pull this up
              val switcher = Switch.method(router, default)(using EventBus.noopPublish)
              (switcher, env + (desc -> switcher))
  }
