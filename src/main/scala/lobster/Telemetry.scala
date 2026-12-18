// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.*
import java.lang.management.ManagementFactory
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.metrics.Meter
import org.typelevel.otel4s.sdk.OpenTelemetrySdk
import org.typelevel.otel4s.sdk.TelemetryResource
import org.typelevel.otel4s.sdk.exporter.otlp.autoconfigure.OtlpExportersAutoConfigure
import scribe.writer.ConsoleWriter

object Telemetry:

  private val serviceName    = BuildInfo.name
  private val serviceversion = BuildInfo.version

  private val attributes = Attributes(
    Attribute("service.name", serviceName),
    Attribute("service.version", serviceversion)
  )

  enum Enabled:
    case Yes, No, LoadTest

  def enabled: Resource[IO, Meter[IO]] =
    OpenTelemetrySdk
      .autoConfigured[IO]: builder =>
        builder
          .addExportersConfigurer(OtlpExportersAutoConfigure[IO])
          .addResourceCustomizer: (resource, _) =>
            val custom = TelemetryResource(attributes)
            resource.mergeUnsafe(custom)
      .evalMap: base =>
        base.sdk.meterProvider.get(serviceName)

  def disabled: Resource[IO, Meter[IO]] =
    Resource.pure(Meter.noop[IO])

  def loadTest(serviceNameOverride: Option[String]): Resource[IO, Meter[IO]] =
    val effectiveName       = serviceNameOverride.getOrElse(serviceName)
    val effectiveAttributes = Attributes(
      Attribute("service.name", effectiveName),
      Attribute("service.version", serviceversion)
    )
    OpenTelemetrySdk
      .autoConfigured[IO]: builder =>
        builder
          .addExportersConfigurer(OtlpExportersAutoConfigure[IO])
          .addResourceCustomizer: (resource, _) =>
            val custom = TelemetryResource(effectiveAttributes)
            resource.mergeUnsafe(custom)
      .evalMap: base =>
        base.sdk.meterProvider.get(effectiveName)
      .flatMap(jvmMetrics(_).map(_ => Meter.noop[IO]))

  private def jvmMetrics(meter: Meter[IO]): Resource[IO, Unit] =
    val memory   = ManagementFactory.getMemoryMXBean
    val cpuGauge = ManagementFactory.getOperatingSystemMXBean match
      case os: com.sun.management.OperatingSystemMXBean =>
        meter
          .observableGauge[Double]("jvm.cpu.recent_utilization")
          .withDescription("Recent CPU utilization for the JVM process")
          .withUnit("1")
          .createWithCallback: obs =>
            IO.delay(os.getProcessCpuLoad).flatMap(obs.record(_))
          .map(_ => ())
      case _ => Resource.unit
    for
      _ <- meter
        .observableGauge[Long]("jvm.memory.heap.used")
        .withDescription("JVM heap memory used")
        .withUnit("By")
        .createWithCallback: obs =>
          IO.delay(memory.getHeapMemoryUsage.getUsed).flatMap(obs.record(_))
      _ <- cpuGauge
    yield ()

  def initialize(enabled: Enabled, serviceNameOverride: Option[String] = None): Resource[IO, Meter[IO]] =
    enabled match
      case Enabled.Yes      => Telemetry.enabled
      case Enabled.No       => Telemetry.disabled
      case Enabled.LoadTest => Telemetry.loadTest(serviceNameOverride)

def initializeLogging(minimumLogLevel: scribe.Level): IO[Unit] =
  IO.delay {
    scribe.Logger.root
      .clearHandlers()
      .clearModifiers()
      .withMinimumLevel(minimumLogLevel)
      .withHandler(
        formatter = scribe.format.Formatter.compact,
        writer = JsonLogTransformer.writer(ConsoleWriter),
        minimumLevel = Some(minimumLogLevel)
      )
      .replace()
  }
