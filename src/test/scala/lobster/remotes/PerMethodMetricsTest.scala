// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.IO
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import lobster.Fixtures.*
import lobster.MetricsProbe.Point
import lobster.cache.ResponseCache
import lobster.desc.CacheDesc
import lobster.remotes.PerMethodMetricsTest.*
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

/**
 * Covers the per-method breakdown of the three instruments added for issue #349:
 * `lobster_remote_response_bytes`, `lobster_backpressure_rejected_number`, and
 * `lobster_remote_cache_hit_number`.
 */
class PerMethodMetricsTest extends munit.CatsEffectSuite {

  // ---- 1. per-method response size ----------------------------------------

  test("response bytes are recorded once per response object, with the method attribute") {
    val req = batchOf(List("eth_blockNumber", "eth_getBalance", "eth_blockNumber"))

    MetricsProbe
      .collect { meter =>
        Instruments.init(meter).flatMap { instruments =>
          Instrumented("node", Layer.Backend, instruments, RemoteMock(42, healthy = true))(req).compile.drain
        }
      }
      .map { metrics =>
        val points = MetricsProbe.histogramPoints(metrics, "lobster_remote_response_bytes")
        assertEquals(countByMethod(points), Map("eth_blockNumber" -> 2L, "eth_getBalance" -> 1L))
        assertEquals(points.map(attr(_, "remote.name")).distinct, List("node"))
        assertEquals(points.map(attr(_, "layer")).distinct, List("backend"))
      }
  }

  test("response bytes measure each response object, not the whole batch") {
    val req = batchOf(List("eth_blockNumber", "eth_getBalance"))

    MetricsProbe
      .collect { meter =>
        Instruments.init(meter).flatMap { instruments =>
          Instrumented("node", Layer.Backend, instruments, RemoteMock(7, healthy = true))(req).compile.drain
        }
      }
      .map { metrics =>
        val sums     = MetricsProbe.histogramSums(metrics, "lobster_remote_response_bytes")
        val expected = jsonRespBytes(RequestID.Num(1), 7).length.toDouble

        // One measurement per response object, each holding its own size, not the batch total.
        assertEquals(sums.size, 2)
        assert(sums.forall(_._2 == expected), s"expected $expected per object, got $sums")
      }
  }

  test("a response object split across frames is recorded as one measurement") {
    val req  = RPCRequest(RequestBody.single(mkJrpcRequest("eth_call", id = 1)))
    val mock = CachedTest.MultiFrameMock(AtomicInteger(0), result = 42)

    MetricsProbe
      .collect { meter =>
        Instruments.init(meter).flatMap { instruments =>
          Instrumented("node", Layer.Backend, instruments, mock)(req).compile.drain
        }
      }
      .map { metrics =>
        val points = MetricsProbe.histogramPoints(metrics, "lobster_remote_response_bytes")
        assertEquals(countByMethod(points), Map("eth_call" -> 1L))
      }
  }

  test("an errored response resets the accumulator instead of leaking into the next object") {
    val req = batchOf(List("failing_method", "eth_blockNumber"))

    MetricsProbe
      .collect { meter =>
        Instruments.init(meter).flatMap { instruments =>
          Instrumented("node", Layer.Backend, instruments, ErrorThenOkRemote)(req).compile.drain
        }
      }
      .map { metrics =>
        val sums = MetricsProbe.histogramSums(metrics, "lobster_remote_response_bytes").toMap
        // Only the object that reaches BodyEnd is measured, and it carries its own size only.
        assertEquals(sums.size, 1)
        val (attributes, bytes) = sums.head
        assertEquals(attributes("method"), "eth_blockNumber")
        assertEquals(bytes, jsonRespBytes(RequestID.Num(2), 1).length.toDouble)
      }
  }

  // ---- 2. per-method backpressure rejection count --------------------------

  test("rejected calls are counted per method") {
    val req = batchOf(List("eth_blockNumber", "eth_getBalance", "eth_blockNumber", "eth_blockNumber"))

    MetricsProbe
      .collect { meter =>
        BackpressureInstruments.init("guard", meter).flatMap { instruments =>
          Backpressure(RemoteMock(1, healthy = true), alwaysRejects, instruments)(req).compile.drain
        }
      }
      .map { metrics =>
        val points = MetricsProbe.counterPoints(metrics, "lobster_backpressure_rejected_number")
        assertEquals(countByMethod(points), Map("eth_blockNumber" -> 3L, "eth_getBalance" -> 1L))
        assertEquals(points.map(attr(_, "remote.name")).distinct, List("guard"))
        // The total still equals the token cost of the batch.
        assertEquals(points.map(_.value).sum, 4L)
      }
  }

  test("admitted calls record no rejection") {
    MetricsProbe
      .collect { meter =>
        BackpressureInstruments.init("guard", meter).flatMap { instruments =>
          Backpressure(RemoteMock(1, healthy = true), alwaysAdmits, instruments)(someRequest).compile.drain
        }
      }
      .map(metrics => assertEquals(MetricsProbe.counterPoints(metrics, "lobster_backpressure_rejected_number"), Nil))
  }

  // ---- 3. per-method oversized-batch rejection count (BACK-12543) ----------

  test("rejected oversized batches are counted per method") {
    val req = batchOf(List("eth_blockNumber", "eth_getBalance", "eth_blockNumber"))

    MetricsProbe
      .collect { meter =>
        OversizedBatchInstruments.init(meter).flatMap(_.recordRejected(req.body))
      }
      .map { metrics =>
        val points = MetricsProbe.counterPoints(metrics, "lobster_incoming_batch_rejected_number")
        assertEquals(countByMethod(points), Map("eth_blockNumber" -> 2L, "eth_getBalance" -> 1L))
      }
  }

  // ---- 4. per-method cache hit and miss ------------------------------------

  test("cache hits and misses are counted per method") {
    val cacheDesc = CacheDesc(maxBytes = 64L * 1024L)
    val warm      = batchOf(List("method_a", "method_b"))
    val mixed     = batchOf(List("method_a", "method_b", "method_c"))

    MetricsProbe
      .collect { meter =>
        ResponseCache.of(cacheDesc, "cache", Meter.noop[IO]).use { cache =>
          Instruments.init(meter).flatMap { instruments =>
            val inner  = CachedTest.CountingPerRequestMock(AtomicInteger(0))
            val cached = new Cached(inner, cache, 60.seconds, "cache", instruments)
            cached(warm).compile.drain *> cached(mixed).compile.drain
          }
        }
      }
      .map { metrics =>
        val points = MetricsProbe.counterPoints(metrics, "lobster_remote_cache_hit_number")
        val byKey  = points.map(point => (attr(point, "method"), attr(point, "hit")) -> point.value).toMap

        // First batch: both methods miss. Second batch: both are hits, and method_c misses.
        assertEquals(
          byKey,
          Map(
            ("method_a", "false") -> 1L,
            ("method_b", "false") -> 1L,
            ("method_c", "false") -> 1L,
            ("method_a", "true")  -> 1L,
            ("method_b", "true")  -> 1L
          )
        )
        assertEquals(points.map(attr(_, "remote.name")).distinct, List("cache"))
      }
  }

  test("a cache hit is counted once, not twice") {
    val cacheDesc = CacheDesc(maxBytes = 64L * 1024L)
    val req       = RPCRequest(RequestBody.single(mkJrpcRequest("method_a", id = 1)))

    MetricsProbe
      .collect { meter =>
        ResponseCache.of(cacheDesc, "cache", Meter.noop[IO]).use { cache =>
          Instruments.init(meter).flatMap { instruments =>
            val inner  = CachedTest.CountingPerRequestMock(AtomicInteger(0))
            val cached = new Cached(inner, cache, 60.seconds, "cache", instruments)
            // First call misses and warms the cache. Second call hits.
            cached(req).compile.drain *> cached(req).compile.drain
          }
        }
      }
      .map { metrics =>
        val hits = MetricsProbe.counterPoints(metrics, "lobster_remote_cache_hit_number")
        // The hit lands in the cache counter only. `Cached` no longer reports to the request counter.
        assertEquals(hits.filter(attr(_, "hit") == "true").map(_.value), List(1L))
        assertEquals(MetricsProbe.counterPoints(metrics, "lobster_remote_request_number"), Nil)
      }
  }
}

object PerMethodMetricsTest:

  def batchOf(methods: List[String]): RPCRequest =
    val reqs = methods.zipWithIndex.map((method, i) => mkJrpcRequest(method, id = i + 1))
    RPCRequest(RequestBody.multiple(NonEmptyList.fromListUnsafe(reqs)))

  def attr(point: Point, key: String): String = point.attributes(key)

  def countByMethod(points: List[Point]): Map[String, Long] =
    points.map(point => attr(point, "method") -> point.value).toMap

  def jsonRespBytes(id: RequestID, result: Int): Array[Byte] =
    val idJson = id match
      case RequestID.Num(v) => v.asJson
      case RequestID.Txt(v) => v.asJson
    Json.obj("jsonrpc" -> "2.0".asJson, "id" -> idJson, "result" -> result.asJson).noSpaces.getBytes("UTF-8")

  val alwaysAdmits: BackpressureStrategy = new BackpressureStrategy:
    override def acquire(cost: Long): IO[Admission] = IO.pure(Admission.Admitted)

  val alwaysRejects: BackpressureStrategy = new BackpressureStrategy:
    private val info = RateLimitInfo(limit = 1, remaining = 0, resetAt = Instant.EPOCH, retryAfter = 1.second)
    override def acquire(cost: Long): IO[Admission] = IO.pure(Admission.Rejected(info))

  /**
   * Errors on the first call of the batch and answers the second one.
   */
  object ErrorThenOkRemote extends Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      val calls = req.body.toList
      val error = ResponseFrame.lobsterErrorResponse(calls.head.id, JrpcErrors.internalError("boom"))
      val ok    = Fixtures.bodyEnd(jsonRespBytes(calls(1).id, 1), calls(1).id)
      Stream.emits(List(error, ok))
    override def healthCheck: Check = Check.always
