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
          val remote = authToken match
            case None => Http4sRemote(client, Uri.unsafeFromString(uri), None)
            case Some(auth) =>
              Http4sRemote(client, Uri.unsafeFromString(uri), Some(BasicCredentials.fromString(auth).get))
          store(desc, remote).as(remote)

        case desc: RemoteDesc.CircuitBreaker =>
          for

            guarded <- fetch(desc.guarded)

            config = CircuitBreakerRemote.Config(
              resetTimeout = desc.resetTimeout,
              maxFailures = desc.maxFailures,
              maxResetTimeout = desc.maxResetTimeout,
              openWhen = desc.openWhen.map(_.compile)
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

            remote = JrpcFailover(headRemote, fallbackRemote, f.compile)(using bus)

            _ <- store(desc, remote)
          yield remote

        case RemoteDesc.Switch(remotesDesc, default) =>
          for
            remotes <- remotesDesc.traverse((name, desc) => fetch(desc).tupleLeft(name))
            default <- fetch(default)

            switcher = Switch.method(remotes.toMap, default)(using bus)

            _ <- store(desc, switcher)
          yield switcher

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
            result = Rewrite.create(remote, mapping.toMap)
            _ <- store(desc, result)
          yield result
  }
