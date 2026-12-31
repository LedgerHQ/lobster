// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.IO
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import lobster.Fixtures.*
import lobster.MetricsProbe.Point
import lobster.desc.StoreBackpressureDesc
import lobster.desc.StoreStrategyDesc
import lobster.remotes.PerMethodMetricsTest.*
import org.typelevel.otel4s.Attributes
import scala.concurrent.duration.*

/**
 * Covers the per-method breakdown of the three instruments added for issue #349:
 * `lobster_remote_response_bytes`, `lobster_backpressure_rejected_number`, and
 * `lobster_remote_cache_hit_number`.
 */
class PerMethodMetricsTest extends munit.CatsEffectSuite {

  // ---- 1. per-method response size ----------------------------------------

  test("response bytes are recorded in a per-method histogram on the frontend layer") {
    val req = batchOf(List("eth_blockNumber", "eth_getBalance", "eth_blockNumber"))

    MetricsProbe
      .collect { meter =>
        Instruments.init(meter).flatMap { instruments =>
          Instrumented("/", Layer.Frontend, instruments, RemoteMock(42, healthy = true))(req).compile.drain
        }
      }
      .map { metrics =>
        val points = MetricsProbe.histogramPoints(metrics, "lobster_remote_response_bytes")
        val sums   = MetricsProbe.histogramSums(metrics, "lobster_remote_response_bytes")
        val bytes  = (id: Int) => jsonRespBytes(RequestID.Num(id), 42).length.toLong

        assertEquals(
          countByMethod(points),
          Map("eth_blockNumber" -> 2L, "eth_getBalance" -> 1L)
        )
        assertEquals(
          sumByMethod(sums),
          Map("eth_blockNumber" -> (bytes(1) + bytes(3)), "eth_getBalance" -> bytes(2))
        )
        assertEquals(points.map(attr(_, "remote.name")).distinct, List("/"))
        assertEquals(points.map(attr(_, "layer")).distinct, List("frontend"))
      }
  }

  test("the backend layer records no response bytes") {
    MetricsProbe
      .collect { meter =>
        Instruments.init(meter).flatMap { instruments =>
          Instrumented("node", Layer.Backend, instruments, RemoteMock(42, healthy = true))(someRequest).compile.drain
        }
      }
      .map(metrics => assertEquals(MetricsProbe.histogramPoints(metrics, "lobster_remote_response_bytes"), Nil))
  }

  test("an empty result counts as a failed backend RPC") {
    val miss = new Remote:
      def apply(req: RPCRequest): ResponseStream =
        ResponseStream.errors(
          req.body.toList.map(_.id),
          JrpcErrors.internalError("Empty result"),
          ErrorSource.EmptyResult
        )
      override val healthCheck: Check = Check.always

    MetricsProbe
      .collect { meter =>
        Instruments.init(meter).flatMap { instruments =>
          Instrumented("node", Layer.Backend, instruments, miss)(someRequest).compile.drain
        }
      }
      .map { metrics =>
        val points = MetricsProbe.counterPoints(metrics, "lobster_remote_request_number")
        assertEquals(
          points.map(point => attr(point, "layer") -> attr(point, "success")).toSet,
          Set("backend" -> "false")
        )
      }
  }

  test("a response object split across frames counts all its bytes") {
    val req  = RPCRequest(WireBody.Built(RequestBody.single(mkJrpcRequest("eth_call", id = 1))))
    val mock = CachedTest.MultiFrameMock(AtomicInteger(0), result = 42)

    MetricsProbe
      .collect { meter =>
        Instruments.init(meter).flatMap { instruments =>
          Instrumented("/", Layer.Frontend, instruments, mock)(req).compile.drain
        }
      }
      .map { metrics =>
        val sums = MetricsProbe.histogramSums(metrics, "lobster_remote_response_bytes")
        assertEquals(sumByMethod(sums), Map("eth_call" -> jsonRespBytes(RequestID.Num(1), 42).length.toLong))
      }
  }

  test("an errored response resets the accumulator instead of leaking into the next object") {
    val req = batchOf(List("failing_method", "eth_blockNumber"))

    MetricsProbe
      .collect { meter =>
        for
          instruments <- Instruments.init(meter)
          seen        <- IO.ref(List.empty[ResponseStream.Completion])
          remote: Remote = Instrumented("/", Layer.Frontend, instruments, ErrorThenOkRemote)
          _      <- remote.applyObserved(req)(event => seen.update(event :: _)).drain
          events <- seen.get
        yield assertEquals(events.reverse.map(_.isInstanceOf[ResponseStream.Completion.Success]), List(false, true))
      }
      .map { metrics =>
        val calls = MetricsProbe.counterPoints(metrics, "lobster_remote_request_number")
        assertEquals(countByMethod(calls), Map("failing_method" -> 1L, "eth_blockNumber" -> 1L))
        val sums = MetricsProbe.histogramSums(metrics, "lobster_remote_response_bytes")
        assertEquals(sumByMethod(sums), Map("eth_blockNumber" -> jsonRespBytes(RequestID.Num(2), 1).length.toLong))
      }
  }

  test("BodyEnd without id resets the accumulator without recording bytes or requestCount") {
    val req    = batchOf(List("unknown_id_method", "eth_blockNumber"))
    val remote = new Remote:
      override def apply(r: RPCRequest): ResponseStream = TestStream:
        val unnamed =
          ResponseFrame.BodyEnd(fs2.Chunk.array("""{"jsonrpc":"2.0","result":1}""".getBytes("UTF-8")), IDContext.Absent)
        val ok = Fixtures.bodyEnd(jsonRespBytes(RequestID.Num(2), 1), RequestID.Num(2))
        Stream.emits(List(unnamed, ok))
      override def healthCheck: Check = Check.always

    MetricsProbe
      .collect { meter =>
        Instruments.init(meter).flatMap { instruments =>
          Instrumented("/", Layer.Frontend, instruments, remote)(req).compile.drain
        }
      }
      .map { metrics =>
        val byteSums = MetricsProbe.histogramSums(metrics, "lobster_remote_response_bytes")
        assertEquals(
          sumByMethod(byteSums),
          Map("eth_blockNumber" -> jsonRespBytes(RequestID.Num(2), 1).length.toLong)
        )
        val reqPoints = MetricsProbe.counterPoints(metrics, "lobster_remote_request_number")
        assertEquals(countByMethod(reqPoints), Map("eth_blockNumber" -> 1L))
      }
  }

  test("reusing the same Instrumented stream isolates pendingBytes across interrupted runs and records batch status") {
    val req       = RPCRequest(WireBody.Built(RequestBody.single(mkJrpcRequest("eth_call", id = 1))))
    val fullBytes = jsonRespBytes(RequestID.Num(1), 42)
    val split     = fullBytes.length / 2
    val ctx       = Fixtures.idContextOf(fullBytes, RequestID.Num(1))
    val chunked   = new Remote:
      override def apply(r: RPCRequest): ResponseStream = TestStream:
        Stream.chunk(
          fs2.Chunk.singleton(ResponseFrame.Header(fs2.Chunk.array(fullBytes.take(split)), IDContext.Pending))
        ) ++
          Stream.chunk(fs2.Chunk.singleton(ResponseFrame.BodyEnd(fs2.Chunk.array(fullBytes.drop(split)), ctx)))
      override def healthCheck: Check = Check.always

    MetricsProbe
      .collect { meter =>
        Instruments.init(meter).flatMap { instruments =>
          val instr   = Instrumented("/", Layer.Frontend, instruments, chunked)
          val stream  = instr(req)
          val failing = Instrumented(
            "/",
            Layer.Frontend,
            instruments,
            new Remote:
              override def apply(r: RPCRequest): ResponseStream = TestStream:
                Stream.raiseError[IO](new IllegalStateException("boom"))
              override def healthCheck: Check = Check.always
          )
          // First run stops after Header (before BodyEnd); its bytes must not leak into the second run.
          stream.take(1).compile.drain *> stream.compile.drain *> failing(req).compile.drain.attempt.void
        }
      }
      .map { metrics =>
        val byteSums = MetricsProbe.histogramSums(metrics, "lobster_remote_response_bytes")
        assertEquals(sumByMethod(byteSums), Map("eth_call" -> fullBytes.length.toLong))
        val batchPoints = MetricsProbe.counterPoints(metrics, "lobster_remote_batch_number")
        val byStatus    = batchPoints.map(p => attr(p, "status") -> p.value).toMap
        assertEquals(byStatus, Map("success" -> 2L, "error" -> 1L))
        val errPoint = batchPoints.find(attr(_, "status") == "error").get
        assertEquals(attr(errPoint, "error.class"), "java.lang.IllegalStateException")
      }
  }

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

  test("store rejections count keys and writes by method without evaluating the rejected payload") {
    MetricsProbe
      .collect { meter =>
        StoreBackpressure.make(Some(StoreBackpressureDesc(1))).flatMap { limit =>
          Memory.resource(StoreStrategyDesc.Memory(1024), name = "shared", meter = meter, backpressure = limit).use {
            guarded =>
              val key = Store.Key("a", None)
              limit.permit.use { _ =>
                guarded.getAll(List(key, Store.Key("b", None))) *> guarded.put(key, fail("rejected payload evaluated"))
              }
          }
        }
      }
      .map { metrics =>
        assertEquals(MetricsProbe.counterPoints(metrics, "lobster_backpressure_rejected_number"), Nil)
        val points = MetricsProbe.counterPoints(metrics, "lobster_store_operation_number")
        assertEquals(
          points.map(p => (attr(p, "method"), attr(p, "operation"), p.value)).toSet,
          Set(("a", "get", 1L), ("b", "get", 1L), ("a", "set", 1L))
        )
        assertEquals(points.map(attr(_, "remote.name")).distinct, List("shared"))
        assert(points.forall(p => attr(p, "outcome") == "skipped" && attr(p, "reason") == "concurrency"))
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
        OversizedBatchInstruments.init(meter).flatMap(_.recordRejected(req.body.parsed))
      }
      .map { metrics =>
        val points = MetricsProbe.counterPoints(metrics, "lobster_incoming_batch_rejected_number")
        assertEquals(countByMethod(points), Map("eth_blockNumber" -> 2L, "eth_getBalance" -> 1L))
      }
  }

  // ---- 4. per-method cache hit and miss ------------------------------------

  test("store counters distinguish methods and skip reasons while durations aggregate them") {
    MetricsProbe
      .collect { meter =>
        Memory.resource(StoreStrategyDesc.Memory(1024), name = "shared", meter = meter).use { memory =>
          val key       = Store.Key("a", None)
          val response  = ResponseStream.Materialized(Chunk.array("""{"result":1}""".getBytes("UTF-8")))
          val entry     = Store.Entry(response)
          val oversized = Store.Entry(response.copy(bytes = Chunk.array(new Array[Byte](1025))))
          for
            _ <- memory.put(key, StoredResponse(entry, 1.minute.fromNow))
            _ <- memory.put(key, StoredResponse(entry, (-1).second.fromNow))
            _ <- memory.put(key, StoredResponse(oversized, 1.minute.fromNow))
            _ <- memory.getAll(List(key, Store.Key("b", None), Store.Key("c", None)))
          yield ()
        }
      }
      .map { metrics =>
        val operations = MetricsProbe.counterPoints(metrics, "lobster_store_operation_number")
        assert(operations.forall(p => attr(p, "remote.name") == "shared" && attr(p, "strategy") == "memory"))
        assertEquals(
          operations
            .map(p =>
              (
                attr(p, "method"),
                attr(p, "operation"),
                attr(p, "outcome"),
                p.attributes.getOrElse("reason", ""),
                p.value
              )
            )
            .toSet,
          Set(
            ("a", "get", "hit", "", 1L),
            ("b", "get", "miss", "not_returned", 1L),
            ("c", "get", "miss", "not_returned", 1L),
            ("a", "set", "success", "", 1L),
            ("a", "set", "skipped", "expired", 1L),
            ("a", "set", "skipped", "capacity", 1L)
          )
        )
        val points = MetricsProbe.histogramPoints(metrics, "lobster_store_operation_duration")
        assert(points.forall(_.attributes.keySet == Set("remote.name", "strategy", "operation", "outcome")))
        assertEquals(
          points.map(p => (attr(p, "operation"), attr(p, "outcome"), p.value)).toSet,
          Set(("get", "hit", 1L), ("get", "miss", 2L), ("set", "success", 1L), ("set", "skipped", 2L))
        )
      }
  }

  test("a store can classify failures without changing the exception or leaking its message into tags") {
    val known = new IllegalStateException("private detail")
    val other = new RuntimeException("unclassified")
    val keys  = List(Store.Key("a", None), Store.Key("b", None))
    MetricsProbe
      .collect { meter =>
        for
          metrics <- StoreInstruments.init(
            meter,
            Attributes.empty,
            { case _: IllegalStateException =>
              StoreInstruments.Result.Error("custom")
            }
          )
          read   <- metrics.read(keys)(IO.raiseError(known)).attempt
          write  <- metrics.startWrite("a")
          failed <- write(IO.raiseError(other)).attempt
        yield
          assertEquals(read.left.toOption, Some(known))
          assertEquals(failed.left.toOption, Some(other))
      }
      .map { metrics =>
        val points = MetricsProbe.counterPoints(metrics, "lobster_store_operation_number")
        assertEquals(
          points.map(p => (attr(p, "method"), attr(p, "operation"), attr(p, "reason"))).toSet,
          Set(("a", "get", "custom"), ("b", "get", "custom"), ("a", "set", "other"))
        )
        assert(points.forall(p => attr(p, "outcome") == "error" && p.value == 1L))
      }
  }

  test("cache hits and misses are counted per method") {
    val cacheDesc = StoreStrategyDesc.Memory(maxBytes = 64L * 1024L)
    val warm      = batchOf(List("method_a", "method_b"))
    val mixed     = batchOf(List("method_a", "method_b", "method_c"))

    MetricsProbe
      .collect { meter =>
        Memory.resource(cacheDesc).use { cache =>
          Instruments.init(meter).flatMap { instruments =>
            val inner = CachedTest.CountingPerRequestMock(AtomicInteger(0))
            Cached.resource(inner, cache, 60.seconds, "cache", instruments).use { cached =>
              cached(warm).compile.drain *> cached(mixed).compile.drain
            }
          }
        }
      }
      .map { metrics =>
        val points = MetricsProbe.counterPoints(metrics, "lobster_remote_cache_hit_number")
        val byKey  = points.map(point => (attr(point, "method"), attr(point, "outcome")) -> point.value).toMap

        // First batch: both methods miss. Second batch: both are hits, and method_c misses.
        assertEquals(
          byKey,
          Map(
            ("method_a", "miss") -> 1L,
            ("method_b", "miss") -> 1L,
            ("method_c", "miss") -> 1L,
            ("method_a", "hit")  -> 1L,
            ("method_b", "hit")  -> 1L
          )
        )
        assertEquals(points.map(attr(_, "remote.name")).distinct, List("cache"))
      }
  }

  test("a cache hit is counted once, not twice") {
    val cacheDesc = StoreStrategyDesc.Memory(maxBytes = 64L * 1024L)
    val req       = RPCRequest(WireBody.Built(RequestBody.single(mkJrpcRequest("method_a", id = 1))))

    MetricsProbe
      .collect { meter =>
        Memory.resource(cacheDesc).use { cache =>
          Instruments.init(meter).flatMap { instruments =>
            val inner = CachedTest.CountingPerRequestMock(AtomicInteger(0))
            Cached.resource(inner, cache, 60.seconds, "cache", instruments).use { cached =>
              // First call misses and warms the cache. Second call hits.
              cached(req).compile.drain *> cached(req).compile.drain
            }
          }
        }
      }
      .map { metrics =>
        val hits = MetricsProbe.counterPoints(metrics, "lobster_remote_cache_hit_number")
        // The hit lands in the cache counter only. `Cached` no longer reports to the request counter.
        assertEquals(hits.filter(attr(_, "outcome") == "hit").map(_.value), List(1L))
        assertEquals(hits.filter(attr(_, "outcome") == "miss").map(_.value), List(1L))
        assertEquals(MetricsProbe.counterPoints(metrics, "lobster_remote_request_number"), Nil)
      }
  }

  test("a singleflight follower is counted once as coalesced, not as a miss") {
    val cacheDesc = StoreStrategyDesc.Memory(maxBytes = 64L * 1024L)
    val r1        = RPCRequest(WireBody.Built(RequestBody.single(mkJrpcRequest("method_a", id = 1))))
    val r2        = RPCRequest(WireBody.Built(RequestBody.single(mkJrpcRequest("method_a", id = 2))))

    org.typelevel.otel4s.sdk.testkit.metrics.MetricsTestkit.inMemory[IO]().use { testkit =>
      def awaitCoalesced: IO[Unit] =
        testkit.collectMetrics.flatMap { metrics =>
          val joined = MetricsProbe
            .counterPoints(metrics.toList, "lobster_remote_cache_hit_number")
            .exists(p => p.attributes.get("outcome").contains("coalesced") && p.value >= 1L)
          if joined then IO.unit else IO.sleep(5.millis) *> awaitCoalesced
        }

      for
        meter   <- testkit.meterProvider.get("test")
        started <- cats.effect.Deferred[IO, Unit]
        release <- cats.effect.Deferred[IO, Unit]
        _       <- Memory.resource(cacheDesc).use { cache =>
          Instruments.init(meter).flatMap { instruments =>
            val inner = new Remote:
              override def apply(req: RPCRequest): ResponseStream = TestStream:
                Stream.exec(started.complete(()).void *> release.get) ++
                  Stream.emits(req.body.toList.map { r =>
                    val bytes = jsonRespBytes(r.id, 42)
                    Fixtures.bodyEnd(bytes, r.id)
                  })
              override def healthCheck: Check = Check.always

            Cached.resource(inner, cache, 60.seconds, "cache", instruments).use { cached =>
              for
                f1 <- cached(r1).compile.drain.start
                _  <- started.get.timeout(5.seconds)
                f2 <- cached(r2).compile.drain.start
                _  <- awaitCoalesced.timeout(5.seconds)
                _  <- release.complete(())
                _  <- f1.joinWithNever
                _  <- f2.joinWithNever
              yield ()
            }
          }
        }
        metrics <- testkit.collectMetrics
      yield
        val points = MetricsProbe.counterPoints(metrics.toList, "lobster_remote_cache_hit_number")
        val byOut  = points.map(p => attr(p, "outcome") -> p.value).toMap
        assertEquals(byOut, Map("miss" -> 1L, "coalesced" -> 1L))
    }
  }
}

object PerMethodMetricsTest:

  def batchOf(methods: List[String]): RPCRequest =
    val reqs = methods.zipWithIndex.map((method, i) => mkJrpcRequest(method, id = i + 1))
    RPCRequest(WireBody.Built(RequestBody.multiple(NonEmptyList.fromListUnsafe(reqs))))

  def attr(point: Point, key: String): String = point.attributes(key)

  def countByMethod(points: List[Point]): Map[String, Long] =
    points.map(point => attr(point, "method") -> point.value).toMap

  def sumByMethod(sums: List[(Map[String, String], Double)]): Map[String, Long] =
    sums.map((attrs, sum) => attrs("method") -> sum.toLong).toMap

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
    override def apply(req: RPCRequest): ResponseStream = TestStream:
      val calls = req.body.toList
      val error = ResponseFrame.lobsterErrorResponse(calls.head.id, JrpcErrors.internalError("boom"))
      val ok    = Fixtures.bodyEnd(jsonRespBytes(calls(1).id, 1), calls(1).id)
      Stream.emits(List(error, ok))
    override def healthCheck: Check = Check.always
