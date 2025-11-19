package lobster

import cats.data.StateT
import cats.effect
import cats.effect.*
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.circe.given
import lobster.desc.HealthCheckActionDesc
import lobster.desc.HealthCheckDesc
import lobster.desc.RemoteDesc
import lobster.remotes.*
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.client.Client
import org.http4s.headers.Authorization
import org.typelevel.otel4s.metrics.Meter

class Interpreter(meter: Meter[IO]) extends RemoteInterpreter {
  def compileHealthCheckAction(
      client: Client[IO],
      endpoint: RemoteDesc.Endpoint,
      desc: HealthCheckActionDesc
  ): IO[Boolean] =
    val uri         = Uri.unsafeFromString(endpoint.uri)
    val uriWithPath = endpoint.path.fold(uri)(p => uri.addPath(p))
    desc match
      case HealthCheckActionDesc.CheckHttp(path) =>
        val base = Request[IO](Method.GET, uri.addPath(path))
        client.run(base).use(res => IO.pure(res.status == Status.Ok))

      case HealthCheckActionDesc.CheckJrpc(request) =>
        val base = Request[IO](Method.POST, uriWithPath).withEntity(request.asJson)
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
      endpoint: RemoteDesc.Endpoint,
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

  def compileRemote(desc: RemoteDesc): Eff[Remote] =
    desc match
      case endpoint: RemoteDesc.Endpoint =>
        for
          client <- Eff.fromResourceIO(
            LobsterClient.of(ignoreInvalidCert = endpoint.ignoreInvalidCert, timeoutOpt = endpoint.timeout)
          )
          uri         = Uri.unsafeFromString(endpoint.uri)
          uriWithPath = endpoint.path.fold(uri)(p => uri.addPath(p))

          authedClient = endpoint.authToken.flatMap(BasicCredentials.fromString) match
            case Some(token) =>
              Client.apply[IO](req => client.run(req.putHeaders(Authorization(token))))
            case None => client

          check <- Eff.fromResourceIO(compileHealthCheck(authedClient, endpoint, endpoint.healthDesc))

          remote = HttpRemote(authedClient, uriWithPath, check, endpoint.version)

          instr <- Eff.fromIO(Instrumented.init(meter, endpoint.name, remote))
        yield instr

      case RemoteDesc.LoadBalancer(remotesDesc) =>
        for
          weighted <- remotesDesc.traverse((desc, weight) => run(desc).tupleRight(weight))
          remote   <- Eff.fromIO(LoadBalancer(weighted.toMap))
        yield remote

      case RemoteDesc.FallBack(headDesc, fallbackDesc) =>
        for
          headRemote     <- run(headDesc)
          fallbackRemote <- run(fallbackDesc)
        yield Fallback(headRemote, fallbackRemote)

      case RemoteDesc.Failover(headDesc, fallbackDesc, _) =>
        for
          headRemote     <- run(headDesc)
          fallbackRemote <- run(fallbackDesc)
        yield Failover(headRemote, fallbackRemote)

      case RemoteDesc.Failover2(headDesc, fallbackDesc, _) =>
        for
          headRemote     <- run(headDesc)
          fallbackRemote <- run(fallbackDesc)
        yield Failover2(headRemote, fallbackRemote)

      case RemoteDesc.Switch(remotesDesc, default, healthMode) =>
        for
          remotes <- remotesDesc.traverse((name, desc) => run(desc).tupleLeft(name))
          default <- run(default)
        yield Switch.method(remotes.toMap, default, healthMode)

      case RemoteDesc.Rewrite(remoteDesc, mapping) =>
        for remote <- run(remoteDesc)
        yield Rewrite.create(remote, mapping)

      case RemoteDesc.Instrumented(childDesc, name) =>
        for
          child <- run(childDesc)
          instr <- Eff.fromIO(Instrumented.init(meter, name, child))
        yield instr

  override def run(desc: RemoteDesc): Eff[Remote] =
    StateT.get[ResourceIO, Env].map(env => env.get(desc)).flatMap {
      case Some(remote) => remote.pure[Eff]
      case None         =>
        compileRemote(desc).flatMap { remote =>
          StateT.modify[ResourceIO, Env](env => env + (desc -> remote)).as(remote)
        }
    }
}
