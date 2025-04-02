package lobster.http4s

import cats.data.StateT
import cats.effect
import cats.effect.*
import cats.syntax.all.*
import lobster.*
import lobster.events.Event
import lobster.events.Tracer
import lobster.remotes.*
import org.http4s.*
import org.http4s.client.Client
import scala.concurrent.duration.FiniteDuration

def http4sInterpreter(client: Client[IO], bus: Event => IO[Unit]): RemoteInterpreter =
  new RemoteInterpreter {
    override def run(desc: RemoteDesc): Eff[Remote] =
      def fetch(desc: RemoteDesc): Eff[Remote] =
        for
          env <- StateT.get[ResourceIO, Env]
          remote <- env.get(desc) match
            case Some(remote) => remote.pure[Eff]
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
              maxResetTimeout: FiniteDuration,
              openWhen
            ) =>
          for

            guarded <- fetch(guardedDesc)

            config = CircuitBreakerRemote.Config(
              resetTimeout = resetTimeout,
              maxFailures = maxFailures,
              maxResetTimeout = maxResetTimeout,
              openWhen = openWhen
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

            remote = Fallback(headRemote, fallbackRemote)(using bus)

            _ <- store(desc, remote)
          yield remote

        case RemoteDesc.JrpcFailover(headDesc, fallbackDesc, f) =>
          for
            headRemote     <- fetch(headDesc)
            fallbackRemote <- fetch(fallbackDesc)

            remote = JrpcFailover(headRemote, fallbackRemote, f)(using bus)

            _ <- store(desc, remote)
          yield remote

        case RemoteDesc.Switch(remotesDesc, default) =>
          for
            remotes <- remotesDesc.traverse((name, desc) => fetch(desc).tupleLeft(name))
            default <- fetch(default)

            switcher = Switch.method(remotes.toMap, default)(using bus)

            _ <- store(desc, switcher)
          yield switcher

        case RemoteDesc.MapRequest(remoteDesc, f) =>
          for
            remote <- fetch(remoteDesc)
            result = MapRequest(remote, f)
            _ <- store(desc, result)
          yield result

        case RemoteDesc.MapResponse(remoteDesc, f) =>
          for
            remote <- fetch(remoteDesc)
            result = MapResponse(remote, f)
            _ <- store(desc, result)
          yield result

        case RemoteDesc.Tracer(remoteDesc) =>
          for
            remote <- fetch(remoteDesc)
            result = Tracer(remote)(using bus)
            _ <- store(desc, result)
          yield result

        case RemoteDesc.HealthCheck(remoteDesc, method, period) =>
          for
            remote <- fetch(remoteDesc)
            result <- Eff.fromResourceIO(HealthCheck.create(remote, method, period))
            _      <- store(desc, result)
          yield result

        case RemoteDesc.Rewrite(remoteDesc, mapping) =>
          for
            remote <- fetch(remoteDesc)
            result = Rewrite.create(remote, mapping)
            _ <- store(desc, result)
          yield result
  }
