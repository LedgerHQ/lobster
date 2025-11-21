package lobster

import cats.data.StateT
import cats.effect
import cats.effect.*
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.circe.given
import lobster.desc.FlatRemoteDesc
import lobster.desc.HealthCheckActionDesc
import lobster.desc.HealthCheckDesc
import lobster.remotes.*
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.client.Client
import org.http4s.headers.Authorization
import org.typelevel.otel4s.metrics.Meter

class FlatInterpreter(meter: Meter[IO]) extends FlatRemoteInterpreter {
  def compileHealthCheckAction(
      client: Client[IO],
      endpoint: FlatRemoteDesc.Endpoint,
      desc: HealthCheckActionDesc
  ): IO[Boolean] =
    val uri = Uri.unsafeFromString(endpoint.uri).addPath(endpoint.path)
    desc match
      case HealthCheckActionDesc.CheckHttp(path) =>
        val base = Request[IO](Method.GET, uri.addPath(path))
        client.run(base).use(res => IO.pure(res.status == Status.Ok))

      case HealthCheckActionDesc.CheckJrpc(request) =>
        val base = Request[IO](Method.POST, uri).withEntity(request.asJson)
        client.run(base).use { response =>
          val jrpcOK = response.as[WireResponse].attempt.map {
            _.map(_.error.isEmpty).getOrElse(false)
          }

          if response.status == Status.Ok
          then jrpcOK
          else false.pure
        }

  def compileHealthCheck(
      client: Client[IO],
      endpoint: FlatRemoteDesc.Endpoint,
      desc: HealthCheckDesc
  ): ResourceIO[IO[Boolean]] =
    desc match
      case HealthCheckDesc.AlwaysEnabled => IO.pure(true).pure

      case HealthCheckDesc.AlwaysDisabled => IO.pure(false).pure

      case HealthCheckDesc.Periodic(action, period) =>
        val check = compileHealthCheckAction(client, endpoint, action)
        IO.ref(false).toResource.flatMap { ref =>
          val tick = check.attempt
            .flatMap {
              case Right(bool) => ref.set(bool)
              case Left(_)     => ref.set(false)
            }

          tick.andWait(period).foreverM.background.as(ref.get)
        }

  override def run(desc: FlatRemoteDesc, context: Map[String, FlatRemoteDesc]): FlatEff[Remote] =
    val next: FlatRemoteDesc => FlatEff[Remote] =
      desc => run(desc, context)

    def deref(ref: FlatRemoteDesc.Ref): FlatEff[Remote] =
      StateT.get[ResourceIO, FlatEnv].flatMap { env =>
        env.get(ref) match
          case Some(remote) => remote.pure
          case None         =>
            context.get(ref.name) match
              case Some(value) =>
                next(value)
                  .flatTap(remote => StateT.modify[ResourceIO, FlatEnv](_ + (ref -> remote)))
              case None => Exception(s"Undefined reference: ${ref.name}").raiseError
      }

    val inner: FlatRemoteDesc.Value => FlatEff[Remote] =
      case remote: FlatRemoteDesc.Endpoint =>
        for
          client <- FlatEff.fromResourceIO(
            LobsterClient.of(ignoreInvalidCert = remote.ignoreInvalidCert, timeoutOpt = remote.timeout)
          )
          uri         = Uri.unsafeFromString(remote.uri)
          uriWithPath = uri.addPath(remote.path)

          authedClient = BasicCredentials.fromString(remote.authToken) match
            case Some(token) =>
              Client.apply[IO](req => client.run(req.putHeaders(Authorization(token))))
            case None => client

          check <- FlatEff.fromResourceIO(compileHealthCheck(authedClient, remote, remote.healthDesc))

          http = HttpRemote(authedClient, uriWithPath, check, remote.version)

          instr <- FlatEff.fromIO(Instrumented.init(meter, remote.name, http))
        yield instr

      case remote: FlatRemoteDesc.LoadBalancer =>
        val branches = remote.remotes.traverse { branch =>
          next(branch.remote).tupleRight(branch.weight)
        }
        branches.flatMap(remotes => FlatEff.fromIO(LoadBalancer(remotes.toMap)))

      case remote: FlatRemoteDesc.FallBack =>
        (next(remote.primary), next(remote.fallback)).mapN(Fallback.apply)

      case remote: FlatRemoteDesc.Failover =>
        (next(remote.primary), next(remote.fallback)).mapN(Failover.apply)

      case remote: FlatRemoteDesc.Failover2 =>
        (next(remote.primary), next(remote.fallback)).mapN(Failover2.apply)

      case remote: FlatRemoteDesc.Switch =>
        val branches = remote.remotes.traverse { branch =>
          next(branch.remote).tupleLeft(branch.name)
        }
        val default = next(remote.default)

        (branches, default).mapN { (branches, default) =>
          Switch.method(branches.toMap, default, remote.healthMode)
        }

      case remote: FlatRemoteDesc.Rewrite =>
        for parent <- next(remote.remote)
        yield Rewrite.create(parent, remote.mapping)

      case remote: FlatRemoteDesc.Instrumented =>
        next(remote.remote).flatMap { child =>
          FlatEff.fromIO(Instrumented.init(meter, remote.name, child))
        }

    desc match
      case ref: FlatRemoteDesc.Ref    => deref(ref)
      case desc: FlatRemoteDesc.Value => inner(desc)
}
