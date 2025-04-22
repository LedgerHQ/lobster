package lobster.remotes

import cats.effect.*
import cats.effect.Resource.ExitCase
import cats.syntax.all.*
import java.util.concurrent.TimeUnit
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Counter
import org.typelevel.otel4s.metrics.Histogram
import org.typelevel.otel4s.metrics.Meter

case class Instruments(
    batchCount: Counter[IO, Long],
    batchDuration: Histogram[IO, Long],
    requestCount: Counter[IO, Long]
):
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

    val batchNumber = meter
      .counter[Long](s"lobster.remote.$name.batch.number")
      .withDescription("Number of network round trips (batches made by the http remote)")
      .withUnit("{batch}")

    val batchDuration = meter
      .histogram[Long](s"lobster.remote.$name.batch.duration")
      .withDescription("Histogram of network round trips")
      .withUnit("ms")

    val requestNumber = meter
      .counter[Long](s"lobster.remote.$name.request.number")
      .withDescription("Number of requests made by the http remote across all batches")
      .withUnit("{request}")

    (batchNumber.create, batchDuration.create, requestNumber.create).mapN(Instruments.apply)

  def noop: Instruments = Instruments(
    batchCount = Counter.noop[IO, Long],
    batchDuration = Histogram.noop[IO, Long],
    requestCount = Counter.noop[IO, Long]
  )
}
