package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import com.comcast.ip4s.*
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.metrics.Meter
import org.typelevel.otel4s.sdk.OpenTelemetrySdk
import org.typelevel.otel4s.sdk.TelemetryResource
import org.typelevel.otel4s.sdk.exporter.otlp.autoconfigure.OtlpExportersAutoConfigure

object Lobster:

  private val name    = BuildInfo.name
  private val version = BuildInfo.version

  private val attributes = Attributes(
    Attribute("service.name", name),
    Attribute("service.version", version)
  )

  private val getMeter: Resource[IO, Meter[IO]] =
    OpenTelemetrySdk
      .autoConfigured[IO]: builder =>
        builder
          .addExportersConfigurer(OtlpExportersAutoConfigure[IO])
          .addResourceCustomizer: (resource, _) =>
            val custom = TelemetryResource(attributes)
            resource.mergeUnsafe(custom)
      .flatMap: base =>
        base.sdk.meterProvider.get(name).toResource

  def of(
      desc: RemoteDesc,
      host: Host = host"0.0.0.0",
      port: Port = port"8082",
      adminHost: Host = host"0.0.0.0",
      adminPort: Port = port"18082"
  ): IO[Unit] =
    (for {
      meter  <- getMeter
      client <- LobsterClient.of
      remote <- Http4sInterpreter(meter, client).runA(desc)
      _      <- LobsterServer.entrypoint(host, port, remote)
      _      <- LobsterServer.admin(adminHost, adminPort, remote)
    } yield ()).useForever
