// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.*
import cats.effect.Resource.ExitCase
import cats.syntax.all.*
import java.util.concurrent.TimeUnit
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Counter
import org.typelevel.otel4s.metrics.Gauge
import org.typelevel.otel4s.metrics.Histogram
import org.typelevel.otel4s.metrics.Meter

case class Instruments(
    health: Gauge[IO, Long],
    batchCount: Counter[IO, Long],
    batchDuration: Histogram[IO, Long],
    requestCount: Counter[IO, Long],
    incomingRequestCount: Counter[IO, Long],
    batchResponseBytes: Histogram[IO, Long]
):
  def recordHealth(check: Boolean, attributes: Attribute[?]*): IO[Unit] =
    if check then health.record(1L, attributes) else health.record(0L, attributes)

  def recordBatchBytes(bytes: Long, attributes: Attribute[?]*): IO[Unit] =
    batchResponseBytes.record(bytes, attributes)

  def recordBatch(attributes: Attribute[?]*): Resource[IO, Unit] =
    batchDuration
      .recordDuration(TimeUnit.MILLISECONDS, attributes)
      .onFinalizeCase:
        case ExitCase.Succeeded =>
          batchCount.inc(attributes :+ Attribute("status", "success"))
        case ExitCase.Errored(e) =>
          batchCount.inc(attributes :+ Attribute("status", "error") :+ Attribute("error.class", e.getClass.getName))
        case ExitCase.Canceled =>
          batchCount.inc(attributes :+ Attribute("status", "canceled"))

object Instruments {
  def init(meter: Meter[IO]): IO[Instruments] =
    // for units conventions, see https://opentelemetry.io/docs/specs/semconv/general/metrics/#instrument-units

    val health = meter
      .gauge[Long](s"lobster_remote_health")
      .withDescription("Health of the remote service")
      .withUnit("{health}")
      .create

    val batchNumber = meter
      .counter[Long](s"lobster_remote_batch_number")
      .withDescription("Number of network round trips (batches made by the http remote)")
      .withUnit("{batch}")
      .create

    val batchDuration = meter
      .histogram[Long](s"lobster_remote_batch_duration")
      .withDescription("Histogram of network round trips")
      .withUnit("ms")
      .create

    val requestNumber = meter
      .counter[Long](s"lobster_remote_request_number")
      .withDescription("Number of requests made by the http remote across all batches")
      .withUnit("{request}")
      .create

    val incomingRequestNumber = meter
      .counter[Long]("lobster_incoming_request_number")
      .withDescription("Number of HTTP requests received by the server before routing")
      .withUnit("{request}")
      .create

    val batchResponseBytesHistogram = meter
      .histogram[Long]("lobster_remote_batch_response_bytes")
      .withDescription("Size in bytes of the response body streamed back per batch")
      .withUnit("By")
      .create

    (health, batchNumber, batchDuration, requestNumber, incomingRequestNumber, batchResponseBytesHistogram)
      .mapN(Instruments.apply)

  def noop: Instruments = Instruments(
    health = Gauge.noop[IO, Long],
    batchCount = Counter.noop[IO, Long],
    batchDuration = Histogram.noop[IO, Long],
    requestCount = Counter.noop[IO, Long],
    incomingRequestCount = Counter.noop[IO, Long],
    batchResponseBytes = Histogram.noop[IO, Long]
  )
}
