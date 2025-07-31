package lobster

import cats.data.StateT
import cats.effect
import cats.effect.*
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.circe.given
import lobster.remotes.*
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.client.Client
import org.http4s.headers.Authorization
import org.typelevel.otel4s.metrics.Meter

class Interpreter(meter: Meter[IO]) extends RemoteInterpreter {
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
      case endpoint: RemoteDesc.Endpoint =>
        Eff.fromResourceIO(LobsterClient.of(ignoreInvalidCert = endpoint.ignoreInvalidCert)).flatMap { client =>
          val uri         = Uri.unsafeFromString(endpoint.uri)
          val uriWithPath = endpoint.path.fold(uri)(p => uri.addPath(p))

          val authedClient = endpoint.authToken.flatMap(BasicCredentials.fromString) match
            case Some(token) =>
              Client.apply[IO](req => client.run(req.putHeaders(Authorization(token))))
            case None => client

          def compileHealthCheckAction(desc: HealthCheckActionDesc): IO[Boolean] =
            desc match
              case HealthCheckActionDesc.CheckHttp(path) =>
                val base = Request[IO](Method.GET, uri.addPath(path))
                authedClient.run(base).use(res => IO.pure(res.status == Status.Ok))

              case HealthCheckActionDesc.CheckJrpc(request) =>
                val base = Request[IO](Method.POST, uriWithPath).withEntity(request.asJson)
                authedClient.run(base).use { response =>
                  val compiled = response.body
                    .through(streams.byteStreamToResponseBody(Shape.Single))
                    .forall(_.error.isEmpty)
                    .compile
                    .lastOrError
                  val jrpcOK = compiled.attempt.map {
                    case Right(flag) => flag
                    case Left(_)     => false
                  }

                  if response.status == Status.Ok
                  then jrpcOK
                  else false.pure
                }

          def compileHealthCheck(desc: HealthCheckDesc, instr: Instruments): ResourceIO[IO[Boolean]] =
            desc match
              case HealthCheckDesc.AlwaysEnabled =>
                Resource.eval(instr.health.record(1L).as(true.pure))

              case HealthCheckDesc.AlwaysDisabled =>
                Resource.eval(instr.health.record(0L).as(false.pure))

              case HealthCheckDesc.Periodic(action, period) =>
                val check = compileHealthCheckAction(action)
                IO.ref(false).toResource.flatMap { ref =>
                  val tick = check.attempt
                    .flatMap {
                      case Right(bool) => ref.set(bool)
                      case Left(_)     => ref.set(false)
                    }

                  val record = ref.get.flatMap {
                    case true  => instr.health.record(1L)
                    case false => instr.health.record(0L)
                  }

                  (tick *> record).andWait(period).foreverM.background.as(ref.get)
                }

          Eff.fromIO(Instruments.init(meter, endpoint.name)).flatMap { instr =>
            Eff.fromResourceIO(compileHealthCheck(endpoint.healthDesc, instr)).flatMap { check =>
              val remote = Instrumented(instr, HttpRemote(authedClient, uriWithPath, check, endpoint.version))
              store(desc, remote).as(remote)
            }
          }
        }

      case RemoteDesc.LoadBalancer(remotesDesc) =>
        for
          weighted <- remotesDesc.traverse((desc, weight) => fetch(desc).tupleRight(weight))

          remote <- Eff.fromIO(LoadBalancer(weighted.toMap))

          _ <- store(desc, remote)
        yield remote

      case RemoteDesc.FallBack(headDesc, fallbackDesc) =>
        for
          headRemote     <- fetch(headDesc)
          fallbackRemote <- fetch(fallbackDesc)

          remote = Fallback(headRemote, fallbackRemote)

          _ <- store(desc, remote)
        yield remote

      case RemoteDesc.JrpcFailover(headDesc, fallbackDesc, f) =>
        for
          headRemote     <- fetch(headDesc)
          fallbackRemote <- fetch(fallbackDesc)

          remote = JrpcFailover(headRemote, fallbackRemote, f.compile)

          _ <- store(desc, remote)
        yield remote

      case RemoteDesc.Switch(remotesDesc, default) =>
        for
          remotes <- remotesDesc.traverse((name, desc) => fetch(desc).tupleLeft(name))
          default <- fetch(default)

          switcher = Switch.method(remotes.toMap, default)

          _ <- store(desc, switcher)
        yield switcher

      case RemoteDesc.Rewrite(remoteDesc, mapping) =>
        for
          remote <- fetch(remoteDesc)
          result = Rewrite.create(remote, mapping)
          _ <- store(desc, result)
        yield result
}
