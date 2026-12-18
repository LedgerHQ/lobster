// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.*
import cats.effect.Resource.ExitCase
import cats.syntax.all.*
import java.util.concurrent.TimeUnit
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.metrics.BucketBoundaries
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
    responseBytes: Histogram[IO, Long],
    cacheHitCount: Counter[IO, Long],
    coalesceJoinedCount: Counter[IO, Long]
):
  def recordHealth(check: Boolean, attributes: Attribute[?]*): IO[Unit] =
    if check then health.record(1L, attributes) else health.record(0L, attributes)

  def recordResponseBytes(bytes: Long, attributes: Attribute[?]*): IO[Unit] =
    responseBytes.record(bytes, attributes)

  def recordCacheOutcome(reqs: List[WireRequest], hit: Boolean, attributes: Attribute[?]*): IO[Unit] =
    Instruments.addByMethod(cacheHitCount, reqs, attributes :+ Attribute("hit", hit))

  def recordCoalesceJoined(method: RpcMethod, attributes: Attribute[?]*): IO[Unit] =
    coalesceJoinedCount.inc((attributes :+ Attribute("method", method.value))*)

  def recordBatch(attributes: Attribute[?]*): Resource[IO, Unit] =
    val base      = Attributes.fromSpecific(attributes)
    val success   = base + Attribute("status", "success")
    val canceled  = base + Attribute("status", "canceled")
    val errorBase = base + Attribute("status", "error")
    batchDuration
      .recordDuration(TimeUnit.MILLISECONDS, base)
      .onFinalizeCase:
        case ExitCase.Succeeded  => batchCount.inc(success)
        case ExitCase.Errored(e) => batchCount.inc(errorBase + Attribute("error.class", e.getClass.getName))
        case ExitCase.Canceled   => batchCount.inc(canceled)

object Instruments {

  /**
   * Adds one point per JSON-RPC method. The value is the number of calls that use the method.
   */
  def addByMethod(counter: Counter[IO, Long], reqs: List[WireRequest], attributes: Seq[Attribute[?]]): IO[Unit] =
    reqs
      .groupMapReduce(_.method.value)(_ => 1L)(_ + _)
      .toList
      .traverse_((method, count) => counter.add(count, attributes :+ Attribute("method", method)))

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

    val responseBytes = meter
      .histogram[Long]("lobster_remote_response_bytes")
      .withDescription("Distribution of JSON-RPC response object sizes in bytes")
      .withUnit("By")
      .withExplicitBucketBoundaries(
        BucketBoundaries(1024, 16_384, 65_536, 524_288, 2_097_152, 8_388_608)
      )
      .create

    val cacheHitNumber = meter
      .counter[Long]("lobster_remote_cache_hit_number")
      .withDescription("Number of JSON-RPC calls looked up in the response cache, split by hit and miss")
      .withUnit("{request}")
      .create

    val coalesceJoinedNumber = meter
      .counter[Long]("lobster_remote_coalesce_joined_number")
      .withDescription("Number of JSON-RPC requests deduplicated by joining an identical in-flight upstream call")
      .withUnit("{request}")
      .create

    (
      health,
      batchNumber,
      batchDuration,
      requestNumber,
      incomingRequestNumber,
      responseBytes,
      cacheHitNumber,
      coalesceJoinedNumber
    ).mapN(Instruments.apply)

  def noop: Instruments = Instruments(
    health = Gauge.noop[IO, Long],
    batchCount = Counter.noop[IO, Long],
    batchDuration = Histogram.noop[IO, Long],
    requestCount = Counter.noop[IO, Long],
    incomingRequestCount = Counter.noop[IO, Long],
    responseBytes = Histogram.noop[IO, Long],
    cacheHitCount = Counter.noop[IO, Long],
    coalesceJoinedCount = Counter.noop[IO, Long]
  )
}
