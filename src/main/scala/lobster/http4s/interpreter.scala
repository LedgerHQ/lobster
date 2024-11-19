package lobster.http4s

import cats.data.StateT
import cats.effect
import cats.effect.*
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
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
    override def run(desc: RemoteDesc): Eff[Remote] =
      def fetch(desc: RemoteDesc): Eff[Remote] =
        for
          env <- StateT.get[ResourceIO, Env]
          remote <- env.get(desc) match
            case Some(remote) => StateT.pure[ResourceIO, Env, Remote](remote)
            case None         => run(desc)
        yield remote

      def store(desc: RemoteDesc, remote: Remote): Eff[Unit] =
        StateT.modify[ResourceIO, Env](env => env + (desc -> remote))

      desc match
        case RemoteDesc.Endpoint(uri, authToken) =>
          val builder = authToken match
            case ""   => Http4sRemote.builder
            case auth => Http4sRemote.builder.withAuthToken(auth)
          val remote = builder(client, Uri.unsafeFromString(uri))
          store(desc, remote).as(remote)

        case RemoteDesc.CircuitBreaker(
              guardedDesc: RemoteDesc,
              maxFailures: Int,
              resetTimeout: FiniteDuration,
              maxResetTimeout: FiniteDuration
            ) =>
          for

            guarded <- fetch(guardedDesc)

            config = CircuitBreakerRemote.Config(
              resetTimeout = resetTimeout,
              maxFailures = maxFailures,
              maxResetTimeout = maxResetTimeout
            )

            remote <- Eff.fromIO(CircuitBreakerRemote.build(guarded, config))
            _      <- store(desc, remote)
          yield remote

        case RemoteDesc.LoadBalancer(remotesDesc) =>
          for
            weighted <- remotesDesc.traverse((desc, wieght) => fetch(desc).tupleRight(wieght))

            remote <- Eff.fromIO(LoadBalancer(weighted.toMap))

            _ <- store(desc, remote)
          yield remote

        case RemoteDesc.FallBack(headDesc, fallbackDesc) =>
          for
            headRemote     <- fetch(headDesc)
            fallbackRemote <- fetch(fallbackDesc)

            remote = Fallback(headRemote, fallbackRemote)(using EventBus.noopPublish)

            _ <- store(desc, remote)
          yield remote

        case RemoteDesc.Switch(remotesDesc, default) =>
          for
            remotes <- remotesDesc.toList.traverse((name, desc) => fetch(desc).tupleLeft(name))
            default <- fetch(default)

            switcher = Switch.method(remotes.toMap, default)(using EventBus.noopPublish)

            _ <- store(desc, switcher)
          yield switcher

  }
