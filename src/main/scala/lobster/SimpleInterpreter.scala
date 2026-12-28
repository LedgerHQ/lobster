// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.data.StateT
import cats.effect
import cats.effect.*
import cats.syntax.all.*
import io.circe.syntax.*
import lobster.*
import lobster.cache.MemoryRemote
import lobster.cache.RemoteStore
import lobster.cache.ResponseCache
import lobster.circe.given
import lobster.desc.BackpressureStrategyDesc
import lobster.desc.HealthCheckActionDesc
import lobster.desc.HealthCheckDesc
import lobster.desc.LoadBalancerStrategyDesc
import lobster.desc.RemoteDesc
import lobster.postgres.PostgresRemote
import lobster.remotes.*
import lobster.streams.decode
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.client.Client
import org.http4s.client.websocket.WSClient
import org.http4s.client.websocket.WSRequest
import org.http4s.headers.Authorization
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*
import scribe.cats.io.*

class SimpleInterpreter(meter: Meter[IO]) {

  def compileHealthCheckAction(
      client: Client[IO],
      endpoint: RemoteDesc.HttpEndpoint,
      desc: HealthCheckActionDesc
  ): IO[Boolean] =
    val baseUri = Uri.unsafeFromString(endpoint.uri)
    val uri     = if endpoint.path.isEmpty then baseUri else baseUri.addPath(endpoint.path)
    desc match
      case HealthCheckActionDesc.CheckHttp(path) =>
        val base = Request[IO](Method.GET, if path.isEmpty then uri else uri.addPath(path))
        client
          .run(base)
          .use(res => IO.pure(res.status == Status.Ok))
          .handleErrorWith(err =>
            warn(s"[HTTP health] GET $uri failed: ${err.getClass.getSimpleName}: ${err.getMessage}").as(false)
          )

      case HealthCheckActionDesc.CheckJrpc(request) =>
        val base = Request[IO](Method.POST, uri).withEntity(request.asJson)
        client
          .run(base)
          .use { response =>
            val jrpcOK = response.body
              .through(decode)
              .collect:
                case _: ResponseFrame.BodyEnd      => true
                case _: ResponseFrame.ErrorBodyEnd => false
              .compile
              .last
              .map(_.getOrElse(false))

            if response.status == Status.Ok
            then jrpcOK
            else false.pure
          }
          .handleErrorWith(err =>
            warn(s"[JRPC health] POST $uri failed: ${err.getClass.getSimpleName}: ${err.getMessage}").as(false)
          )

      case HealthCheckActionDesc.CheckJrpcWs() =>
        false.pure

  def compileHealthCheck(
      client: Client[IO],
      endpoint: RemoteDesc.HttpEndpoint,
      desc: HealthCheckDesc
  ): ResourceIO[Check] =
    desc match
      case HealthCheckDesc.AlwaysEnabled            => Check.always.pure
      case HealthCheckDesc.AlwaysDisabled           => Check.never.pure
      case HealthCheckDesc.Periodic(action, period) =>
        Check.periodic(period)(compileHealthCheckAction(client, endpoint, action))

  def compileWsHealthCheckAction(
      wsClient: WSClient[IO],
      uri: Uri,
      headers: Headers,
      desc: HealthCheckActionDesc
  ): IO[Boolean] =
    desc match
      case HealthCheckActionDesc.CheckJrpcWs() =>
        wsClient
          .connectHighLevel(WSRequest(uri, headers, Method.GET))
          .use(_ => IO.pure(true))
          .timeout(5.seconds)
          .handleErrorWith(err =>
            warn(s"[WS health] connection to $uri failed: ${err.getClass.getSimpleName}: ${err.getMessage}").as(false)
          )
      case _ => IO.pure(false) // CheckHttp / CheckJrpc are not valid for a WS endpoint

  def compileWsHealthCheck(
      wsClient: WSClient[IO],
      uri: Uri,
      headers: Headers,
      desc: HealthCheckDesc
  ): ResourceIO[Check] =
    desc match
      case HealthCheckDesc.AlwaysEnabled            => Check.always.pure
      case HealthCheckDesc.AlwaysDisabled           => Check.never.pure
      case HealthCheckDesc.Periodic(action, period) =>
        Check.periodic(period)(compileWsHealthCheckAction(wsClient, uri, headers, action))

  private def buildHttpEndpoint(remote: RemoteDesc.HttpEndpoint, exposeMetadata: Boolean): Eff[Remote] =
    for
      client <- Eff.fromResourceIO(
        LobsterClient.of(
          meter,
          remote.name,
          ignoreInvalidCert = remote.ignoreInvalidCert,
          timeoutOpt = remote.timeout
        )
      )
      uri         = Uri.unsafeFromString(remote.uri)
      uriWithPath = if remote.path.isEmpty then uri else uri.addPath(remote.path)

      authedClient = BasicCredentials.fromString(remote.authToken) match
        case Some(token) =>
          Client.apply[IO](req => client.run(req.putHeaders(Authorization(token))))
        case None => client

      check <- Eff.fromResourceIO(compileHealthCheck(authedClient, remote, remote.healthDesc))
      http  <- Eff.fromResourceIO(
        HttpRemote.of(
          authedClient,
          uriWithPath,
          check,
          remote.version,
          meter,
          remote.name,
          exposeMetadata,
          remote.retries
        )
      )
      instr <- Eff.fromResourceIO(Instrumented.init(meter, remote.name, Layer.Backend, http))
    yield instr

  private def buildWsEndpoint(remote: RemoteDesc.WsEndpoint, exposeMetadata: Boolean): Eff[Remote] =
    for
      wsClient <- Eff.fromResourceIO(LobsterWsClient.of(ignoreInvalidCert = remote.ignoreInvalidCert))
      uri     = Uri.unsafeFromString(remote.uri)
      headers = BasicCredentials.fromString(remote.authToken) match
        case Some(token) => Headers(Authorization(token))
        case None        => Headers.empty
      check <- Eff.fromResourceIO(compileWsHealthCheck(wsClient, uri, headers, remote.healthDesc))
      ws = WsRemote(
        wsClient,
        WSRequest(uri, headers, Method.GET),
        check,
        remote.name,
        remote.timeout.getOrElse(WsRemote.defaultTimeout),
        exposeMetadata
      )
      instr <- Eff.fromResourceIO(Instrumented.init(meter, remote.name, Layer.Backend, ws))
    yield instr

  def run(desc: RemoteDesc, context: Map[String, RemoteDesc], exposeMetadata: Boolean = false): Eff[Remote] =
    val next: RemoteDesc => Eff[Remote] =
      desc => run(desc, context, exposeMetadata)

    def deref(ref: RemoteDesc.Ref): Eff[Remote] =
      StateT.get[ResourceIO, Env].flatMap { env =>
        env.get(ref) match
          case Some(remote) => remote.pure
          case None         =>
            context.get(ref.name) match
              case Some(value) =>
                next(value)
                  .flatTap(remote => StateT.modify[ResourceIO, Env](_ + (ref -> remote)))
              case None => Exception(s"Undefined reference: ${ref.name}").raiseError
      }

    val inner: RemoteDesc.Value => Eff[Remote] =
      case remote: RemoteDesc.HttpEndpoint => buildHttpEndpoint(remote, exposeMetadata)
      case remote: RemoteDesc.WsEndpoint   => buildWsEndpoint(remote, exposeMetadata)

      case remote: RemoteDesc.LoadBalancer =>
        remote.strategy match
          case LoadBalancerStrategyDesc.WeightedRoundRobin(weighted) =>
            val branches = weighted.traverse(branch => next(branch.remote).tupleRight(branch.weight))
            branches.flatMap(remotes => Eff.fromIO(LoadBalancer.weightedRoundRobin(remotes.toMap)))
          case d: LoadBalancerStrategyDesc.PeakEwma =>
            val isFailure = ErrorContext.failurePredicate(d.nonErrorHttpStatusCodes.toSet, d.jrpcErrorCodes.toSet)
            val branches  = d.remotes.traverse(next)
            branches.flatMap(remotes =>
              Eff.fromIO(LoadBalancer.peakEwma(remotes, decay = d.decay, isFailure = isFailure))
            )

      case remote: RemoteDesc.FallBack =>
        (next(remote.primary), next(remote.fallback)).mapN(Fallback.apply)

      case remote: RemoteDesc.Failover =>
        (next(remote.primary), next(remote.fallback))
          .mapN(Failover(_, _, remote.mode, remote.nonFailoverErrorCodes.toSet, remote.failoverOnEmptyResult))

      case remote: RemoteDesc.Switch =>
        val branches = remote.remotes.traverse { branch =>
          next(branch.remote).tupleLeft(branch.name)
        }
        val default = next(remote.default)

        (branches, default).mapN { (branches, default) =>
          Switch.method(branches.toIndexedSeq, default, remote.healthMode, remote.routing)
        }

      case remote: RemoteDesc.QueryParamSwitch =>
        val branches = remote.remotes.traverse { branch =>
          next(branch.remote).tupleLeft(branch.value)
        }
        val default = next(remote.default)
        (branches, default).mapN { (branches, default) =>
          Switch.queryParam(remote.key, branches.toMap, default, remote.healthMode)
        }

      case remote: RemoteDesc.ParamSwitch =>
        val branches = remote.remotes.traverse { branch =>
          next(branch.remote).tupleLeft(branch.value)
        }
        val default = next(remote.default)
        (branches, default).tupled.flatMap { (branches, default) =>
          Switch.param(remote.path, branches.toMap, default, remote.healthMode) match
            case Right(sw) => sw.pure
            case Left(err) => IllegalArgumentException(err).raiseError
        }

      case RemoteDesc.Deny => Eff.fromIO(IO.pure(Deny))

      case remote: RemoteDesc.MethodFilter =>
        for child <- next(remote.remote)
        yield MethodFilter(child, remote.mode, remote.methods)

      case remote: RemoteDesc.Rewrite =>
        for parent <- next(remote.remote)
        yield Rewrite(parent, remote.mapping)

      case remote: RemoteDesc.Instrumented =>
        next(remote.remote).flatMap { child =>
          Eff.fromResourceIO(Instrumented.init(meter, remote.name, Layer.Backend, child))
        }

      case remote: RemoteDesc.Cache =>
        for
          child     <- next(remote.remote)
          store     <- next(remote.store)
          responses <- Eff.fromResourceIO[ResponseCache](store match
            case memory: MemoryRemote => Resource.pure(memory) // read directly, without building requests
            case _                    => RemoteStore.resource(store))
          instruments <- Eff.fromIO(Instruments.init(meter))
          cached      <- Eff.fromResourceIO(Cached.resource(child, responses, remote.ttl, remote.name, instruments))
        yield cached

      case remote: RemoteDesc.Memory => Eff.fromResourceIO(MemoryRemote.resource(remote))

      case remote: RemoteDesc.Postgresql =>
        Eff.fromResourceIO(
          PostgresRemote.resource(remote).flatMap(Instrumented.init(meter, remote.name, Layer.Store, _))
        )

      case remote: RemoteDesc.Backpressure =>
        next(remote.remote).flatMap { child =>
          val strategyRes = remote.strategy match
            case d: BackpressureStrategyDesc.TokenBucket =>
              TokenBucket.resource(d.capacity, d.refresh, remote.name, meter)
          for
            strategy    <- Eff.fromResourceIO(strategyRes)
            instruments <- Eff.fromIO(BackpressureInstruments.init(remote.name, meter))
          yield new Backpressure(child, strategy, instruments)
        }

      case remote: RemoteDesc.OutlierDetection =>
        val isFailure =
          ErrorContext.failurePredicate(remote.nonErrorHttpStatusCodes.toSet, remote.jrpcErrorCodes.toSet)
        val metricName = remote.remote match
          case RemoteDesc.Ref(refName)    => refName
          case d: RemoteDesc.HttpEndpoint => d.name
          case d: RemoteDesc.WsEndpoint   => d.name
          case d: RemoteDesc.Instrumented => d.name
          case d: RemoteDesc.Cache        => d.name
          case d: RemoteDesc.Backpressure => d.name
          case d: RemoteDesc.Postgresql   => d.name
          case _                          => "outlier_detection"
        next(remote.remote).flatMap { child =>
          for
            instruments <- Eff.fromIO(OutlierDetectionInstruments.init(metricName, meter))
            od          <- Eff.fromResourceIO(
              OutlierDetection.make(
                child = child,
                consecutiveFailures = remote.consecutiveFailures,
                baseEjectionTime = remote.baseEjectionTime,
                maxEjectionTime = remote.maxEjectionTime,
                isFailure = isFailure,
                instruments = instruments
              )
            )
          yield od
        }

    desc match
      case ref: RemoteDesc.Ref    => deref(ref)
      case desc: RemoteDesc.Value => inner(desc)

  def runAndInstrument(
      name: String,
      root: RemoteDesc,
      refs: Map[String, RemoteDesc],
      exposeMetadata: Boolean = false
  ): Eff[Remote] =
    run(root, refs, exposeMetadata).flatMap { remote =>
      Eff.fromResourceIO(Instrumented.init(meter, name, Layer.Frontend, remote))
    }
}
