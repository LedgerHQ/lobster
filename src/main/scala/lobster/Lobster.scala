package lobster

import cats.effect.IO
import cats.effect.Spawn
import cats.syntax.all.*
import com.comcast.ip4s.*
import org.http4s.netty.server.NettyServerBuilder
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.sdk.OpenTelemetrySdk
import org.typelevel.otel4s.sdk.TelemetryResource
import org.typelevel.otel4s.sdk.exporter.otlp.autoconfigure.OtlpExportersAutoConfigure
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.*
import sttp.tapir.json.circe.jsonBody
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.http4s.Http4sServerInterpreter
import sttp.tapir.server.http4s.Http4sServerOptions

object Lobster:

  private val name    = lobster.pillars.BuildInfo.name
  private val version = lobster.pillars.BuildInfo.version

  private val attributes = Attributes(
    Attribute("service.name", name),
    Attribute("service.version", version)
  )

  def of(
      desc: RemoteDesc,
      host: Host = host"0.0.0.0",
      port: Port = port"8082"
  ): IO[Unit] =
    val meterR =
      OpenTelemetrySdk
        .autoConfigured[IO]: builder =>
          builder
            .addExportersConfigurer(OtlpExportersAutoConfigure[IO])
            .addResourceCustomizer: (resource, config) =>
              val custom = TelemetryResource(attributes)
              resource.mergeUnsafe(custom)
        .flatMap: base =>
          base.sdk.meterProvider.get(name).toResource

    def probesController: List[ServerEndpoint[Fs2Streams[IO], IO]] =
      def liveness =
        endpoint.in("admin").in("probes").get.in("healthz").description("Liveness probe").out(stringBody)

      def readiness =
        endpoint
          .in("admin")
          .in("probes")
          .get
          .in("health")
          .description("Readiness probe")
          .out(jsonBody[Unit]) // Replace Unit with your readiness response type

      val alive = liveness.serverLogicSuccess(_ => "OK".pure[IO])
      val ready = readiness.serverLogicSuccess(_ => ().pure[IO]) // Need to be implemented
      List(alive, ready)
    end probesController

    val adminServer: IO[Unit] =
      // Http4sServerOptions.default can cause issues because different than Pillars version
      val adminApp = Http4sServerInterpreter[IO](Http4sServerOptions.default).toRoutes(probesController).orNotFound

      (for {
        _ <- NettyServerBuilder[IO].withoutSsl.withNioTransport
          .bindHttp(port.value, host.toString())
          .withHttpApp(adminApp)
          .withoutBanner
          .resource
      } yield ()).useForever
    end adminServer

    (for {
      meter  <- meterR
      client <- LobsterClient.of
      remote <- Http4sInterpreter(meter, client).runA(desc)
      _      <- LobsterServer.of(host, port, remote)
      _      <- Spawn[IO].background(adminServer)
    } yield ()).useForever
