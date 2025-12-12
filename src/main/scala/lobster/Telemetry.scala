// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.*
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
    case Yes, No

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

  def initialize(enabled: Enabled): Resource[IO, Meter[IO]] =
    enabled match
      case Enabled.Yes => Telemetry.enabled
      case Enabled.No  => Telemetry.disabled

def initializeLogging(minimumLogLevel: scribe.Level): IO[Unit] =
  IO.delay {
    scribe.Logger.root
      .clearHandlers()
      .clearModifiers()
      .withHandler(
        formatter = scribe.format.Formatter.compact,
        writer = JsonLogTransformer.writer(ConsoleWriter),
        minimumLevel = Some(minimumLogLevel)
      )
      .replace()
  }
