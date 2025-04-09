package lobster.http4s

import cats.data.StateT
import cats.effect
import cats.effect.*
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.circe.given
import lobster.events.Event
import lobster.events.Tracer
import lobster.remotes.*
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.client.Client
import org.http4s.headers.Authorization
import org.typelevel.otel4s.metrics.Meter

def http4sInterpreter(meter: Meter[IO], client: Client[IO], bus: Event => IO[Unit]): RemoteInterpreter =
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
        case RemoteDesc.Endpoint(name, uriString, authToken, healthDesc) =>
          val uri = Uri.unsafeFromString(uriString)

          val authedClient = authToken.flatMap(BasicCredentials.fromString) match
            case Some(token) =>
              Client.apply[IO](req => client.run(req.putHeaders(Authorization(token))))
            case None => client

          def compileHealthCheck(desc: HealthCheckDesc): ResourceIO[IO[Boolean]] =
            desc match
              case HealthCheckDesc.AlwaysEnabled  => Resource.pure(IO.pure(true))
              case HealthCheckDesc.AlwaysDisabled => Resource.pure(IO.pure(false))
              case HealthCheckDesc.Periodic(check, period) =>
                val inner = compileHealthCheck(check)
                inner.flatMap { check =>
                  IO.ref(false).toResource.flatMap { ref =>
                    val tick = check.attempt.flatMap {
                      case Right(bool) => ref.set(bool)
                      case Left(_)     => ref.set(false)
                    }
                    tick.andWait(period).foreverM.background.as(ref.get)
                  }
                }

              case HealthCheckDesc.CheckHttp(path) =>
                val base = Request[IO](Method.GET, uri / path)
                Resource.pure(authedClient.run(base).use(res => IO.pure(res.status == Status.Ok)))

              case HealthCheckDesc.CheckJrpc(request) =>
                val base = Request[IO](Method.POST, uri).withEntity(request.asJson)
                Resource.pure {
                  authedClient.run(base).use { response =>
                    val jrpcOK = response.as[ResponseBody].attempt.map {
                      case Right(body) => body.forall(_.error.isEmpty)
                      case Left(_)     => false
                    }

                    if response.status == Status.Ok
                    then jrpcOK
                    else false.pure
                  }
                }

          Eff.fromResourceIO(compileHealthCheck(healthDesc)).flatMap { check =>
            Eff.fromIO(Http4sRemote.Instruments.init(meter, name)).flatMap { instr =>
              val remote = Http4sRemote(client, uri, check, instr)
              store(desc, remote).as(remote)
            }
          }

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

        case RemoteDesc.Rewrite(remoteDesc, mapping) =>
          for
            remote <- fetch(remoteDesc)
            result = Rewrite.create(remote, mapping)
            _ <- store(desc, result)
          yield result
  }
