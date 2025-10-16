package lobster.remotes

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
    requestCount: Counter[IO, Long]
):
  def recordHealth(check: Boolean): IO[Unit] =
    if check then health.record(1L) else health.record(0L)

  def recordBatch: Resource[IO, Unit] =
    batchDuration
      .recordDuration(TimeUnit.MILLISECONDS)
      .onFinalizeCase:
        case ExitCase.Succeeded =>
          batchCount.inc(Attribute("status", "success"))
        case ExitCase.Errored(e) =>
          batchCount.inc(Attribute("status", "error"), Attribute("error.class", e.getClass.getName))
        case ExitCase.Canceled =>
          batchCount.inc(Attribute("status", "canceled"))

object Instruments {
  def init(meter: Meter[IO], name: String): IO[Instruments] =
    // for units conventions, see https://opentelemetry.io/docs/specs/semconv/general/metrics/#instrument-units

    val health = meter
      .gauge[Long](s"lobster_remote_${name}_health")
      .withDescription("Health of the remote service")
      .withUnit("{health}")
      .create

    val batchNumber = meter
      .counter[Long](s"lobster_remote_${name}_batch_number")
      .withDescription("Number of network round trips (batches made by the http remote)")
      .withUnit("{batch}")
      .create

    val batchDuration = meter
      .histogram[Long](s"lobster_remote_${name}_batch_duration")
      .withDescription("Histogram of network round trips")
      .withUnit("ms")
      .create

    val requestNumber = meter
      .counter[Long](s"lobster_remote_${name}_request_number")
      .withDescription("Number of requests made by the http remote across all batches")
      .withUnit("{request}")
      .create

    (health, batchNumber, batchDuration, requestNumber).mapN(Instruments.apply)

  def noop: Instruments = Instruments(
    health = Gauge.noop[IO, Long],
    batchCount = Counter.noop[IO, Long],
    batchDuration = Histogram.noop[IO, Long],
    requestCount = Counter.noop[IO, Long]
  )
}
