// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.data.NonEmptyList
import cats.effect.IO
import com.github.benmanes.caffeine.cache.Ticker
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import lobster.*
import lobster.Fixtures.*
import lobster.cache.ResponseCache
import lobster.desc.CacheDesc
import lobster.remotes.CachedTest.*
import org.http4s.Status
import org.typelevel.otel4s.metrics.Meter
import scala.collection.immutable.HashSet
import scala.concurrent.duration.*

class CachedTest extends munit.CatsEffectSuite {

  private val ttl       = 60.seconds
  private val cacheDesc = CacheDesc(maxBytes = 64L * 1024L)

  private def withCached[A](mkInner: AtomicInteger => Remote)(body: (RemoteClient, AtomicInteger) => IO[A]): IO[A] =
    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      val counter = AtomicInteger(0)
      val inner   = mkInner(counter)
      Cached.resource(inner, cache, ttl, "test").use { cached =>
        body(RemoteClient(cached), counter)
      }
    }

  test("cold call forwards to inner and populates cache") {
    withCached(CountingMock(_, result = 42)) { (client, counter) =>
      val req = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))
      client.process(req).map { res =>
        assertEquals(counter.get(), 1)
        assertEquals(res, CompletedResponse.simpleMockWithID(RequestID.Num(1), 42))
      }
    }
  }

  test("warm call is served from cache with the caller's id") {
    withCached(CountingMock(_, result = 42)) { (client, counter) =>
      val req1 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))
      val req2 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 99))

      for
        r1 <- client.process(req1)
        r2 <- client.process(req2)
      yield
        assertEquals(counter.get(), 1)
        assertEquals(r1, CompletedResponse.simpleMockWithID(RequestID.Num(1), 42))
        assertEquals(r2, CompletedResponse.simpleMockWithID(RequestID.Num(99), 42))
    }
  }

  test("error responses are not cached") {
    withCached(ErrorMock(_)) { (client, counter) =>
      val req = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))

      for
        _ <- client.process(req)
        _ <- client.process(req)
      yield assertEquals(counter.get(), 2)
    }
  }

  test("batch with mixed hits and misses only forwards the misses") {
    withCached(CountingPerRequestMock(_)) { (client, counter) =>
      // first call: warm method_a (id=1) and method_b (id=2)
      val warm = httpRequestOf(
        RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("method_a", id = 1), mkJrpcRequest("method_b", id = 2)))
      )

      // second call: method_a and method_b are hits, method_c is a miss
      val mixed = httpRequestOf(
        RequestBody.multiple(
          NonEmptyList.of(
            mkJrpcRequest("method_a", id = 11),
            mkJrpcRequest("method_b", id = 12),
            mkJrpcRequest("method_c", id = 13)
          )
        )
      )

      for
        _      <- client.process(warm)
        before <- IO.delay(counter.get())
        res    <- client.process(mixed)
        after  <- IO.delay(counter.get())
      yield
        // first call: 2 inner requests forwarded (both miss, batch of 2)
        assertEquals(before, 2)
        // second call: only the single miss is forwarded
        assertEquals(after - before, 1)
        // and we still get a frame per outer id
        val expected = HashSet(
          jsonResp(RequestID.Num(11), Json.fromString("method_a")),
          jsonResp(RequestID.Num(12), Json.fromString("method_b")),
          jsonResp(RequestID.Num(13), Json.fromString("method_c"))
        )
        assertEquals(res, CompletedResponse(Status.Ok, expected))
    }
  }

  test("two Cached instances do not share entries") {
    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      val counter = AtomicInteger(0)
      val inner   = CountingMock(counter, result = 42)
      val req     = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))

      Cached.resource(inner, cache, ttl, "test").both(Cached.resource(inner, cache, ttl, "test")).use {
        case (cachedA, cachedB) =>
          for
            _ <- RemoteClient(cachedA).process(req)
            _ <- RemoteClient(cachedB).process(req)
          yield assertEquals(counter.get(), 2)
      }
    }
  }

  test("entries expire after ttl") {
    val ticker = FakeTicker()
    ResponseCache.withTicker(cacheDesc, "test", ticker, Meter.noop[IO]).use { cache =>
      val counter = AtomicInteger(0)
      val inner   = CountingMock(counter, result = 42)
      val req     = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))

      Cached.resource(inner, cache, ttl = 30.seconds, name = "test").use { cached =>
        val client = RemoteClient(cached)
        for
          _ <- client.process(req)
          _ <- IO.delay(ticker.advance(31.seconds))
          _ <- cache.cleanUp
          _ <- client.process(req)
        yield assertEquals(counter.get(), 2)
      }
    }
  }

  test("multi-frame response is cached and warm hit rewrites id") {
    withCached(MultiFrameMock(_, result = 42)) { (client, counter) =>
      val req1 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))
      val req2 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 99))

      for
        r1 <- client.process(req1)
        r2 <- client.process(req2)
      yield
        assertEquals(counter.get(), 1)
        assertEquals(r1, CompletedResponse.simpleMockWithID(RequestID.Num(1), 42))
        assertEquals(r2, CompletedResponse.simpleMockWithID(RequestID.Num(99), 42))
    }
  }

  test("id in header chunk is patched on cache hit") {
    withCached(HeaderOnlyIdMock(_, result = 42)) { (client, counter) =>
      val req1 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))
      val req2 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 99))

      for
        r1 <- client.process(req1)
        r2 <- client.process(req2)
      yield
        assertEquals(counter.get(), 1)
        assertEquals(r1, CompletedResponse.simpleMockWithID(RequestID.Num(1), 42))
        assertEquals(r2, CompletedResponse.simpleMockWithID(RequestID.Num(99), 42))
    }
  }

  test("id token split across frame boundary is patched on cache hit") {
    withCached(SplitIdMock(_, result = 42)) { (client, counter) =>
      val req1 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))
      val req2 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 99))

      for
        r1 <- client.process(req1)
        r2 <- client.process(req2)
      yield
        assertEquals(counter.get(), 1)
        assertEquals(r1, CompletedResponse.simpleMockWithID(RequestID.Num(1), 42))
        assertEquals(r2, CompletedResponse.simpleMockWithID(RequestID.Num(99), 42))
    }
  }

  test("warm hit does not corrupt result when response has 'id' inside the result object") {
    // Bug: indexOfBytes finds the *first* occurrence of "id":N in the stored bytes.
    // When the upstream puts "result" before "id" and the result itself contains "id":N,
    // the wrong byte range is stored, and synthesize splices the new id into the result content
    // instead of the top-level correlation field.
    withCached(ResultBeforeIdMock(_)) { (client, counter) =>
      val req1 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))
      val req2 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 99))

      for
        _  <- client.process(req1)
        r2 <- client.process(req2)
      yield
        assertEquals(counter.get(), 1)
        // result content must be unchanged; only the outer "id" field is rewritten
        val expected =
          CompletedResponse(
            Status.Ok,
            HashSet(
              Json.obj(
                "jsonrpc" -> "2.0".asJson,
                "id"      -> 99.asJson,
                "result"  -> Json.obj("id" -> 1.asJson)
              )
            )
          )
        assertEquals(r2, expected)
    }
  }

  test("warm hit does not corrupt result when id appears inside an array element") {
    withCached(ResultArrayMock(_)) { (client, counter) =>
      val req1 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))
      val req2 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 99))

      for
        _  <- client.process(req1)
        r2 <- client.process(req2)
      yield
        assertEquals(counter.get(), 1)
        val expected =
          CompletedResponse(
            Status.Ok,
            HashSet(
              Json.obj(
                "jsonrpc" -> "2.0".asJson,
                "id"      -> 99.asJson,
                "result"  -> Json.arr(Json.obj("id" -> 1.asJson))
              )
            )
          )
        assertEquals(r2, expected)
    }
  }

  test("entry is cached when result string contains an escaped quote followed by a closing brace") {
    // Without escape tracking, \"} inside the result string would prematurely close the string,
    // expose '}' to the depth counter, corrupt depth from 1 to 0, and cause indexOfBytes to
    // return -1 — silently skipping the cache write entirely.
    withCached(EscapedStringResultMock(_)) { (client, counter) =>
      val req1 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))
      val req2 = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 99))

      for
        _  <- client.process(req1)
        r2 <- client.process(req2)
      yield
        assertEquals(counter.get(), 1)
        val expected =
          CompletedResponse(
            Status.Ok,
            HashSet(
              Json.obj(
                "jsonrpc" -> "2.0".asJson,
                "id"      -> 99.asJson,
                "result"  -> "\"}".asJson // string value: " followed by }
              )
            )
          )
        assertEquals(r2, expected)
    }
  }

  test("warm hit rewrites string id correctly when the same id value appears inside result") {
    withCached(ResultBeforeIdMock(_)) { (client, counter) =>
      val req1 = httpRequestOf(WireRequest(RequestID.Txt("foo"), RpcMethod("eth_blockNumber"), None))
      val req2 = httpRequestOf(WireRequest(RequestID.Txt("bar"), RpcMethod("eth_blockNumber"), None))

      for
        _  <- client.process(req1)
        r2 <- client.process(req2)
      yield
        assertEquals(counter.get(), 1)
        val expected =
          CompletedResponse(
            Status.Ok,
            HashSet(
              Json.obj(
                "jsonrpc" -> "2.0".asJson,
                "id"      -> "bar".asJson,
                "result"  -> Json.obj("id" -> "foo".asJson)
              )
            )
          )
        assertEquals(r2, expected)
    }
  }

  test("errors from inner are returned when there are both cache hits and misses") {
    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      val warmReq = httpRequestOf(mkJrpcRequest("method_a", id = 1))
      val mixed   = httpRequestOf(
        RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("method_a", id = 2), mkJrpcRequest("method_b", id = 3)))
      )
      Cached
        .resource(CountingMock(AtomicInteger(0), result = 42), cache, ttl, "test")
        .both(Cached.resource(NotFoundRemote, cache, ttl, "test"))
        .use { case (warming, cached) =>
          for
            _      <- RemoteClient(warming).process(warmReq)
            result <- RemoteClient(cached).process(mixed)
          yield assertEquals(result.body.size, 2)
        }
    }
  }

  test("entries heavier than maxBytes are rejected outright") {
    // maxBytes smaller than any single response: Caffeine accepts the put but the maintenance
    // task evicts the oversized entry. cleanUp forces that eviction synchronously, otherwise
    // the second get may still observe the entry depending on scheduling.
    val tinyDesc = CacheDesc(maxBytes = 8L)
    ResponseCache.of(tinyDesc, "test", Meter.noop[IO]).use { cache =>
      val counter = AtomicInteger(0)
      val inner   = CountingMock(counter, result = "x".repeat(200))
      val req     = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))

      Cached.resource(inner, cache, ttl, "test").use { cached =>
        val client = RemoteClient(cached)
        for
          _ <- client.process(req)
          _ <- cache.cleanUp
          _ <- client.process(req)
        yield
          // every call hits the inner because nothing fits under the cap
          assertEquals(counter.get(), 2)
      }
    }
  }

  test("cache hit preserves BodyEnd metadata and matches params regardless of JSON object key order") {
    val meta = fs2.Chunk.array(""", "__metadata": {"__lobster_origin": "node1"}""".getBytes("UTF-8"))
    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      val counter = AtomicInteger(0)
      val inner   = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
            val r     = req.body.values.head
            val bytes = s"""{"jsonrpc":"2.0","id":${r.id.show},"result":42}""".getBytes("UTF-8")
            Stream.emit(Fixtures.bodyEnd(bytes, r.id).copy(metadata = Some(meta)))
          }
        override def healthCheck: Check = Check.always

      Cached.resource(inner, cache, ttl, "test").use { cached =>
        val p1   = io.circe.parser.parse("""{"a":1,"b":2}""").toOption.get
        val p2   = io.circe.parser.parse("""{"b":2,"a":1}""").toOption.get
        val req1 = httpRequestOf(WireRequest(RequestID.Num(1), RpcMethod("eth_call"), Some(p1)))
        val req2 = httpRequestOf(WireRequest(RequestID.Num(2), RpcMethod("eth_call"), Some(p2)))

        def run(req: RPCRequest): IO[String] =
          cached(req)
            .through(streams.encode(Shape.Single))
            .compile
            .toList
            .map(chunks => new String(fs2.Chunk.concat(chunks).toArray, "UTF-8"))

        for
          r1 <- run(req1)
          r2 <- run(req2)
        yield
          assertEquals(counter.get(), 1)
          assertEquals(r1, """{"jsonrpc":"2.0","id":1,"result":42, "__metadata": {"__lobster_origin": "node1"}}""")
          assertEquals(r2, """{"jsonrpc":"2.0","id":2,"result":42, "__metadata": {"__lobster_origin": "node1"}}""")
      }
    }
  }

  test("oversized multi-frame response resets tooLarge so a following small response in the same batch is cached") {
    val capDesc = CacheDesc(maxBytes = 80L)
    ResponseCache.of(capDesc, "test", Meter.noop[IO]).use { cache =>
      val counter = AtomicInteger(0)
      val bigBody = "x" * 120
      val inner   = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
            Stream.emits(req.body.toList).flatMap { r =>
              if r.method.value == "big" then
                val full = s"""{"jsonrpc":"2.0","id":${r.id.show},"result":"$bigBody"}""".getBytes("UTF-8")
                val ctx  = Fixtures.idContextOf(full, r.id)
                Stream(
                  ResponseFrame.Header(fs2.Chunk.array(full.take(40))),
                  ResponseFrame.Body(fs2.Chunk.array(full.slice(40, 100))),
                  ResponseFrame.BodyEnd(fs2.Chunk.array(full.drop(100)), Some(ctx))
                )
              else
                val small = s"""{"jsonrpc":"2.0","id":${r.id.show},"result":1}""".getBytes("UTF-8")
                Stream.emit(Fixtures.bodyEnd(small, r.id))
            }
          }
        override def healthCheck: Check = Check.always

      Cached.resource(inner, cache, ttl, "test").use { cached =>
        val client = RemoteClient(cached)
        val batch  = httpRequestOf(
          RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("big", id = 1), mkJrpcRequest("small", id = 2)))
        )

        for
          r1 <- client.process(batch)
          r2 <- client.process(httpRequestOf(mkJrpcRequest("small", id = 3)))
          r3 <- client.process(httpRequestOf(mkJrpcRequest("big", id = 4)))
        yield
          // batch (1 call) + small hit (0 calls) + big miss (1 call) = 2 upstream calls
          assertEquals(r1.body.size, 2)
          assertEquals(r2, CompletedResponse.simpleMockWithID(RequestID.Num(3), 1))
          assertEquals(r3.body.head.hcursor.get[String]("result"), Right(bigBody))
          assertEquals(counter.get(), 2)
      }
    }
  }

  test("requests with different metadata (query params) do not share cache entries") {
    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      val counter = AtomicInteger(0)
      val inner   = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
            val r     = req.body.values.head
            val env   = req.metadata.getOrElse("env", "default")
            val bytes = jsonResp(r.id, Json.fromString(env)).noSpaces.getBytes("UTF-8")
            Stream.emit(Fixtures.bodyEnd(bytes, r.id))
          }
        override def healthCheck: Check = Check.always

      Cached.resource(inner, cache, ttl, "test").use { cached =>
        val client = RemoteClient(cached)
        val reqA   =
          RPCRequest(WireBody.Built(RequestBody.single(mkJrpcRequest("getSlot", id = 1))), metadata = Map("env" -> "a"))
        val reqB =
          RPCRequest(WireBody.Built(RequestBody.single(mkJrpcRequest("getSlot", id = 2))), metadata = Map("env" -> "b"))
        val reqA2 =
          RPCRequest(WireBody.Built(RequestBody.single(mkJrpcRequest("getSlot", id = 3))), metadata = Map("env" -> "a"))

        for
          rA  <- client.process(reqA)
          rB  <- client.process(reqB)
          rA2 <- client.process(reqA2)
        yield
          assertEquals(counter.get(), 2)
          assertEquals(rA, CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(1), Json.fromString("a")))))
          assertEquals(rB, CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(2), Json.fromString("b")))))
          assertEquals(rA2, CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(3), Json.fromString("a")))))
      }
    }
  }

  test("batch with duplicate JSON-RPC IDs does not poison cache for those IDs") {
    withCached(CountingPerRequestMock(_)) { (client, counter) =>
      val dupBatch = httpRequestOf(
        RequestBody.multiple(
          NonEmptyList.of(
            mkJrpcRequest("method_a", id = 1),
            mkJrpcRequest("method_b", id = 1),
            mkJrpcRequest("method_unique", id = 2)
          )
        )
      )

      for
        _  <- client.process(dupBatch)
        rA <- client.process(httpRequestOf(mkJrpcRequest("method_a", id = 10)))
        rB <- client.process(httpRequestOf(mkJrpcRequest("method_b", id = 11)))
        rU <- client.process(httpRequestOf(mkJrpcRequest("method_unique", id = 12)))
      yield
        // 3 from initial batch + 2 misses for ambiguous id=1 items + 0 for cached method_unique = 5
        assertEquals(counter.get(), 5)
        assertEquals(
          rA,
          CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(10), Json.fromString("method_a"))))
        )
        assertEquals(
          rB,
          CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(11), Json.fromString("method_b"))))
        )
        assertEquals(
          rU,
          CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(12), Json.fromString("method_unique"))))
        )
    }
  }

  test("concurrent misses share a single upstream call and invoke cache.put only once") {
    import cats.effect.Deferred
    import cats.effect.Ref
    import java.nio.charset.StandardCharsets.UTF_8

    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { underlying =>
      for
        puts    <- Ref.of[IO, Int](0)
        calls   <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        spyCache = new ResponseCache:
          override def maxBytes: Long              = underlying.maxBytes
          override def get(key: ResponseCache.Key) = underlying.get(key)
          override def cleanUp: IO[Unit]           = underlying.cleanUp
          override def put(
              key: ResponseCache.Key,
              bytes: Array[Byte],
              id: RequestID,
              bounds: (Int, Int),
              ttl: FiniteDuration,
              metadata: Option[fs2.Chunk[Byte]]
          ): IO[Unit] =
            puts.update(_ + 1) *> underlying.put(key, bytes, id, bounds, ttl, metadata)

        payload = "b" * 2048
        inner   = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            val wr   = req.body.values.head
            val json = s"""{"jsonrpc":"2.0","result":"$payload","id":${wr.id.show}}"""
            Stream.eval(calls.update(_ + 1) *> started.complete(()) *> release.get) >>
              Stream
                .emits(json.getBytes(UTF_8).grouped(256).map(fs2.Chunk.array).toVector)
                .flatMap(Stream.chunk)
                .through(streams.decode)
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, spyCache, ttl, "test-single-writer").use { cached =>
          val client = RemoteClient(cached)
          for
            f1        <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 1))).start
            _         <- started.get
            f2        <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 2))).start
            f3        <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 3))).start
            f4        <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 4))).start
            _         <- IO.sleep(20.millis)
            _         <- release.complete(())
            r1        <- f1.joinWithNever
            r2        <- f2.joinWithNever
            r3        <- f3.joinWithNever
            r4        <- f4.joinWithNever
            r5        <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 5)))
            callCount <- calls.get
            putCount  <- puts.get
          yield
            assertEquals(callCount, 1)
            assertEquals(putCount, 1)
            List((1, r1), (2, r2), (3, r3), (4, r4), (5, r5)).foreach { case (id, res) =>
              assertEquals(
                res,
                CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(id), Json.fromString(payload))))
              )
            }
        }
      yield ()
    }
  }

  test("follower joining after TTFB and before BodyEnd still coalesces without a second upstream call") {
    import cats.effect.Deferred
    import cats.effect.Ref
    import java.nio.charset.StandardCharsets.UTF_8

    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { underlying =>
      for
        puts      <- Ref.of[IO, Int](0)
        calls     <- Ref.of[IO, Int](0)
        firstSent <- Deferred[IO, Unit]
        release2  <- Deferred[IO, Unit]
        spyCache = new ResponseCache:
          override def maxBytes: Long              = underlying.maxBytes
          override def get(key: ResponseCache.Key) = underlying.get(key)
          override def cleanUp: IO[Unit]           = underlying.cleanUp
          override def put(
              key: ResponseCache.Key,
              bytes: Array[Byte],
              id: RequestID,
              bounds: (Int, Int),
              ttl: FiniteDuration,
              metadata: Option[fs2.Chunk[Byte]]
          ): IO[Unit] =
            puts.update(_ + 1) *> underlying.put(key, bytes, id, bounds, ttl, metadata)

        payload = "w" * 2048
        inner   = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            val wr    = req.body.values.head
            val json  = s"""{"jsonrpc":"2.0","result":"$payload","id":${wr.id.show}}"""
            val bytes = json.getBytes(UTF_8)
            val mid   = bytes.length / 2
            Stream.exec(calls.update(_ + 1)) ++
              (Stream.chunk(fs2.Chunk.array(bytes.take(mid))) ++
                Stream.exec(firstSent.complete(()) *> release2.get) ++
                Stream.chunk(fs2.Chunk.array(bytes.drop(mid))))
                .through(streams.decode)
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, spyCache, ttl, "test-midstream-join").use { cached =>
          val client = RemoteClient(cached)
          for
            fLeader <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 1))).start
            // Wait until TTFB has ALREADY passed and the leader is mid-download.
            _         <- firstSent.get
            _         <- IO.sleep(20.millis)
            fFollower <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 2))).start
            _         <- IO.sleep(20.millis)
            _         <- release2.complete(())
            rLeader   <- fLeader.joinWithNever
            rFollower <- fFollower.joinWithNever
            callCount <- calls.get
            putCount  <- puts.get
          yield
            assertEquals(callCount, 1)
            assertEquals(putCount, 1)
            assertEquals(
              rLeader,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(1), Json.fromString(payload))))
            )
            assertEquals(
              rFollower,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(2), Json.fromString(payload))))
            )
        }
      yield ()
    }
  }

  test("slow follower over >100 chunks never overflows or truncates") {
    import cats.effect.Deferred
    import java.nio.charset.StandardCharsets.UTF_8

    val payload = "s" * (120 * 128) // ~120 chunks of 128 bytes
    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      for
        started    <- Deferred[IO, Unit]
        release    <- Deferred[IO, Unit]
        leaderDone <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            val wr   = req.body.values.head
            val json = s"""{"jsonrpc":"2.0","id":${wr.id.show},"result":"$payload"}"""
            Stream.eval(started.complete(()) *> release.get) >>
              Stream
                .emits(json.getBytes(UTF_8).grouped(128).map(fs2.Chunk.array).toVector)
                .flatMap(Stream.chunk)
                .through(streams.decode)
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, ttl, "test-slow-follower").use { cached =>
          for
            fLeader <- RemoteClient(cached)
              .process(httpRequestOf(mkJrpcRequest("getBlock", id = 1)))
              .guarantee(leaderDone.complete(()).void)
              .start
            _ <- started.get
            // Slow follower stalls on frame 0 until the leader has completely finished.
            fFollower <- cached(httpRequestOf(mkJrpcRequest("getBlock", id = 2))).zipWithIndex
              .evalMap { case (frame, idx) => if idx == 0 then leaderDone.get.as(frame) else IO.pure(frame) }
              .through(streams.encode(Shape.Single))
              .compile
              .toList
              .map(chunks => new String(fs2.Chunk.concat(chunks).toArray, UTF_8))
              .start
            _         <- IO.sleep(20.millis)
            _         <- release.complete(())
            _         <- fLeader.joinWithNever
            rFollower <- fFollower.joinWithNever
          yield assertEquals(rFollower, s"""{"jsonrpc":"2.0","id":2,"result":"$payload"}""")
        }
      yield ()
    }
  }

  test("leader disconnect after TTFB keeps upstream detached so followers complete and cache is populated") {
    import cats.effect.Deferred
    import cats.effect.Ref
    import java.nio.charset.StandardCharsets.UTF_8

    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { underlying =>
      for
        puts      <- Ref.of[IO, Int](0)
        calls     <- Ref.of[IO, Int](0)
        started   <- Deferred[IO, Unit]
        release1  <- Deferred[IO, Unit]
        firstSent <- Deferred[IO, Unit]
        release2  <- Deferred[IO, Unit]
        spyCache = new ResponseCache:
          override def maxBytes: Long              = underlying.maxBytes
          override def get(key: ResponseCache.Key) = underlying.get(key)
          override def cleanUp: IO[Unit]           = underlying.cleanUp
          override def put(
              key: ResponseCache.Key,
              bytes: Array[Byte],
              id: RequestID,
              bounds: (Int, Int),
              ttl: FiniteDuration,
              metadata: Option[fs2.Chunk[Byte]]
          ): IO[Unit] =
            puts.update(_ + 1) *> underlying.put(key, bytes, id, bounds, ttl, metadata)

        payload = "c" * 2048
        inner   = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            val wr    = req.body.values.head
            val json  = s"""{"jsonrpc":"2.0","result":"$payload","id":${wr.id.show}}"""
            val bytes = json.getBytes(UTF_8)
            val mid   = bytes.length / 2
            Stream.eval(calls.update(_ + 1) *> started.complete(()) *> release1.get) >>
              (Stream.chunk(fs2.Chunk.array(bytes.take(mid))) ++
                Stream.exec(firstSent.complete(()) *> release2.get) ++
                Stream.chunk(fs2.Chunk.array(bytes.drop(mid))))
                .through(streams.decode)
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, spyCache, ttl, "test-detach").use { cached =>
          val client = RemoteClient(cached)
          for
            fLeader   <- cached(httpRequestOf(mkJrpcRequest("getBlock", id = 1))).take(1).compile.drain.start
            _         <- started.get
            fFollower <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 2))).start
            _         <- IO.sleep(20.millis)
            _         <- release1.complete(())
            _         <- firstSent.get
            _         <- fLeader.joinWithNever
            _         <- IO.sleep(20.millis)
            _         <- release2.complete(())
            rFollower <- fFollower.joinWithNever
            rCached   <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 3)))
            callCount <- calls.get
            putCount  <- puts.get
          yield
            assertEquals(callCount, 1)
            assertEquals(putCount, 1)
            assertEquals(
              rFollower,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(2), Json.fromString(payload))))
            )
            assertEquals(
              rCached,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(3), Json.fromString(payload))))
            )
        }
      yield ()
    }
  }

  test("ttl = 0s deduplicates concurrent in-flight requests without caching sequential calls") {
    import cats.effect.Deferred
    import cats.effect.Ref

    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      for
        calls   <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            val r = req.body.values.head
            Stream.eval(calls.updateAndGet(_ + 1)).flatMap { n =>
              val gate  = if n == 1 then Stream.exec(started.complete(()) *> release.get) else Stream.empty
              val bytes = jsonResp(r.id, n.asJson).noSpaces.getBytes("UTF-8")
              gate ++ Stream.emit(Fixtures.bodyEnd(bytes, r.id))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, 0.seconds, "test-zero-ttl").use { cached =>
          val client = RemoteClient(cached)
          for
            f1    <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).start
            _     <- started.get
            f2    <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 2))).start
            _     <- IO.sleep(20.millis)
            _     <- release.complete(())
            r1    <- f1.joinWithNever
            r2    <- f2.joinWithNever
            r3    <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 3)))
            count <- calls.get
          yield
            assertEquals(count, 2)
            assertEquals(r1, CompletedResponse.simpleMockWithID(RequestID.Num(1), 1))
            assertEquals(r2, CompletedResponse.simpleMockWithID(RequestID.Num(2), 1))
            assertEquals(r3, CompletedResponse.simpleMockWithID(RequestID.Num(3), 2))
        }
      yield ()
    }
  }

  test("started ID-first follower finishes cleanly without truncation when response exceeds cache.maxBytes") {
    import cats.effect.Deferred
    import cats.effect.Ref

    val smallCacheDesc = CacheDesc(maxBytes = 128L)
    ResponseCache.of(smallCacheDesc, "test", Meter.noop[IO]).use { cache =>
      for
        calls          <- Ref.of[IO, Int](0)
        headerSent     <- Deferred[IO, Unit]
        followerJoined <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            val r = req.body.values.head
            Stream.eval(calls.updateAndGet(_ + 1)).flatMap { _ =>
              val idVal = r.id match
                case RequestID.Num(v) => v.toString
                case RequestID.Txt(v) => s""""$v""""
              val prefix = s"""{"jsonrpc":"2.0","id":$idVal,"result":"""".getBytes("UTF-8")
              val hCtx   = Fixtures.idContextOf(prefix, r.id)
              val body1  = ("a" * 80).getBytes("UTF-8")
              val body2  = ("b" * 80).getBytes("UTF-8")
              val suffix = """"}""".getBytes("UTF-8")
              val full   = prefix ++ body1 ++ body2 ++ suffix
              val endCtx = Fixtures.idContextOf(full, r.id)
              Stream.emit(ResponseFrame.Header(fs2.Chunk.array(prefix), Some(hCtx))) ++
                Stream.exec(headerSent.complete(()).void *> followerJoined.get) ++
                Stream.emit(ResponseFrame.Body(fs2.Chunk.array(body1))) ++
                Stream.emit(ResponseFrame.Body(fs2.Chunk.array(body2))) ++
                Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(suffix), Some(endCtx)))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, 30.seconds, "test-overflow").use { cached =>
          val client   = RemoteClient(cached)
          val expected = "a" * 80 + "b" * 80
          for
            fLeader   <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 1))).start
            _         <- headerSent.get
            fFollower <- RemoteClient(new Remote:
              override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
                cached(req).evalTap {
                  case _: ResponseFrame.Header => followerJoined.complete(()).void
                  case _                       => IO.unit
                }
              override def healthCheck: Check =
                Check.always).process(httpRequestOf(mkJrpcRequest("getBlock", id = 2))).start
            rLeader   <- fLeader.joinWithNever
            rFollower <- fFollower.joinWithNever
            count     <- calls.get
            // Verify response was NOT cached (next call hits upstream)
            _      <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 3)))
            count2 <- calls.get
          yield
            assertEquals(count, 1)
            assertEquals(count2, 2)
            assertEquals(
              rLeader,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(1), Json.fromString(expected))))
            )
            assertEquals(
              rFollower,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(2), Json.fromString(expected))))
            )
        }
      yield ()
    }
  }

  test("ID-last member split across Body and BodyEnd frames coalesces cleanly for mid-stream follower") {
    import cats.effect.Deferred
    import cats.effect.Ref

    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      for
        calls          <- Ref.of[IO, Int](0)
        bodyEmitted    <- Deferred[IO, Unit]
        releaseBodyEnd <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            val r = req.body.values.head
            Stream.eval(calls.updateAndGet(_ + 1)).flatMap { _ =>
              val idVal = r.id match
                case RequestID.Num(v) => v.toString
                case RequestID.Txt(v) => s""""$v""""
              val header  = """{"jsonrpc":"2.0","result":"solana",""".getBytes("UTF-8")
              val body    = """"id"""".getBytes("UTF-8")      // ID key starts in Body!
              val bodyEnd = s""":$idVal}""".getBytes("UTF-8") // ID value ends in BodyEnd!
              val full    = header ++ body ++ bodyEnd
              val endCtx  = Fixtures.idContextOf(full, r.id)
              Stream.emit(ResponseFrame.Header(fs2.Chunk.array(header), None)) ++
                Stream.emit(ResponseFrame.Body(fs2.Chunk.array(body))) ++
                Stream.exec(bodyEmitted.complete(()).void *> releaseBodyEnd.get) ++
                Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(bodyEnd), Some(endCtx)))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, 30.seconds, "test-split-id-last").use { cached =>
          val client = RemoteClient(cached)
          for
            fLeader   <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 1))).start
            _         <- bodyEmitted.get
            fFollower <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 2))).start
            _         <- IO.sleep(20.millis)
            _         <- releaseBodyEnd.complete(())
            rLeader   <- fLeader.joinWithNever
            rFollower <- fFollower.joinWithNever
            count     <- calls.get
          yield
            assertEquals(count, 1)
            assertEquals(
              rLeader,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(1), Json.fromString("solana"))))
            )
            assertEquals(
              rFollower,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(2), Json.fromString("solana"))))
            )
        }
      yield ()
    }
  }

  test("leader disconnect while leader channel is full unblocks detached producer for follower") {
    import cats.effect.Deferred
    import cats.effect.Ref

    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      for
        calls          <- Ref.of[IO, Int](0)
        gotHeader      <- Deferred[IO, Unit]
        followerJoined <- Deferred[IO, Unit]
        chunksCount = 40 // Well above LeaderChannelCapacity = 16
        inner       = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            val r = req.body.values.head
            Stream.eval(calls.updateAndGet(_ + 1)).flatMap { _ =>
              val idVal = r.id match
                case RequestID.Num(v) => v.toString
                case RequestID.Txt(v) => s""""$v""""
              val prefix = s"""{"jsonrpc":"2.0","id":$idVal,"result":"""".getBytes("UTF-8")
              val hCtx   = Fixtures.idContextOf(prefix, r.id)
              val piece  = "x" * 16
              val suffix = """"}""".getBytes("UTF-8")
              val full   = prefix ++ (piece * chunksCount).getBytes("UTF-8") ++ suffix
              val endCtx = Fixtures.idContextOf(full, r.id)
              Stream.emit(ResponseFrame.Header(fs2.Chunk.array(prefix), Some(hCtx))) ++
                Stream.exec(followerJoined.get) ++
                Stream.emits(List.fill(chunksCount)(ResponseFrame.Body(fs2.Chunk.array(piece.getBytes("UTF-8"))))) ++
                Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(suffix), Some(endCtx)))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, 30.seconds, "test-full-chan-disconnect").use { cached =>
          val client = RemoteClient(cached)
          for
            // Leader pulls Header, then pauses long enough for producer to fill leaderChan (16) and block on send, then cancels!
            fLeader <- cached(httpRequestOf(mkJrpcRequest("getBlock", id = 1)))
              .evalTap {
                case _: ResponseFrame.Header => gotHeader.complete(()).void *> IO.sleep(80.millis)
                case _                       => IO.unit
              }
              .take(1)
              .compile
              .drain
              .start
            _         <- gotHeader.get
            fFollower <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 2))).start
            _         <- IO.sleep(10.millis)
            _         <- followerJoined.complete(())
            _         <- fLeader.joinWithNever
            rFollower <- fFollower.joinWithNever.timeout(5.seconds)
            count     <- calls.get
          yield
            assertEquals(count, 1)
            assertEquals(
              rFollower,
              CompletedResponse(
                Status.Ok,
                HashSet(jsonResp(RequestID.Num(2), Json.fromString("x" * (16 * chunksCount))))
              )
            )
        }
      yield ()
    }
  }

  test("invalid IDContext bounds are rejected from cache and followers fall back cleanly") {
    import cats.effect.Deferred
    import cats.effect.Ref

    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      for
        calls   <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            val r = req.body.values.head
            Stream.eval(calls.updateAndGet(_ + 1)).flatMap { n =>
              val bytes = jsonResp(r.id, n.asJson).noSpaces.getBytes("UTF-8")
              if n == 1 then
                val bogusCtx = IDContext(r.id, from = 0, to = bytes.length + 50) // Out of range!
                Stream.exec(started.complete(()).void *> release.get) ++
                  Stream.emit(ResponseFrame.Header(fs2.Chunk.empty, None)) ++
                  Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(bytes), Some(bogusCtx)))
              else Stream.emit(Fixtures.bodyEnd(bytes, r.id))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, 30.seconds, "test-invalid-bounds").use { cached =>
          val client = RemoteClient(cached)
          for
            fLeader   <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).start
            _         <- started.get
            fFollower <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 2))).start
            _         <- IO.sleep(20.millis)
            _         <- release.complete(())
            rLeader   <- fLeader.joinWithNever
            rFollower <- fFollower.joinWithNever
            count     <- calls.get
          yield
            assertEquals(count, 2)
            assertEquals(rLeader, CompletedResponse.simpleMockWithID(RequestID.Num(1), 1))
            assertEquals(rFollower, CompletedResponse.simpleMockWithID(RequestID.Num(2), 2))
        }
      yield ()
    }
  }

  test("cold concurrent batches and intra-batch duplicates deduplicate via shared flights") {
    import cats.effect.Deferred
    import cats.effect.Ref

    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      for
        upstreamItems <- Ref.of[IO, Int](0)
        started       <- Deferred[IO, Unit]
        release       <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            Stream.eval(upstreamItems.update(_ + req.body.values.size)).flatMap { _ =>
              Stream.exec(started.complete(()).void *> release.get) ++
                Stream.emits(req.body.toList.map { r =>
                  val bytes = jsonResp(r.id, Json.fromString(r.method.value)).noSpaces.getBytes("UTF-8")
                  Fixtures.bodyEnd(bytes, r.id)
                })
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, 30.seconds, "test-cold-batch").use { cached =>
          val client = RemoteClient(cached)
          // Batch 1 has an intra-batch duplicate ("mA" with id=1 and id=2) plus "mB" (id=3)
          val batch1 = RequestBody.multiple(
            NonEmptyList.of(mkJrpcRequest("mA", id = 1), mkJrpcRequest("mA", id = 2), mkJrpcRequest("mB", id = 3))
          )
          // Batch 2 overlaps completely with Batch 1 while Batch 1 is in flight
          val batch2 = RequestBody.multiple(
            NonEmptyList.of(mkJrpcRequest("mA", id = 10), mkJrpcRequest("mB", id = 11))
          )
          for
            f1    <- client.process(httpRequestOf(batch1)).start
            _     <- started.get
            f2    <- client.process(httpRequestOf(batch2)).start
            _     <- IO.sleep(20.millis)
            _     <- release.complete(())
            r1    <- f1.joinWithNever
            r2    <- f2.joinWithNever
            count <- upstreamItems.get
          yield
            // Only 2 unique items ("mA" and "mB") should ever hit upstream!
            assertEquals(count, 2)
            assertEquals(
              r1,
              CompletedResponse(
                Status.Ok,
                HashSet(
                  jsonResp(RequestID.Num(1), Json.fromString("mA")),
                  jsonResp(RequestID.Num(2), Json.fromString("mA")),
                  jsonResp(RequestID.Num(3), Json.fromString("mB"))
                )
              )
            )
            assertEquals(
              r2,
              CompletedResponse(
                Status.Ok,
                HashSet(
                  jsonResp(RequestID.Num(10), Json.fromString("mA")),
                  jsonResp(RequestID.Num(11), Json.fromString("mB"))
                )
              )
            )
        }
      yield ()
    }
  }

  test("intra-batch duplicate with multi-chunk ID-first response does not deadlock on output permit") {
    import cats.effect.Deferred

    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      for
        headerEmitted <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            val r     = req.body.values.head
            val idVal = r.id match
              case RequestID.Num(v) => v.toString
              case RequestID.Txt(v) => s""""$v""""
            val prefix = s"""{"jsonrpc":"2.0","id":$idVal,"result":"""".getBytes("UTF-8")
            val hCtx   = Fixtures.idContextOf(prefix, r.id)
            val body   = ("x" * 64).getBytes("UTF-8")
            val suffix = """"}""".getBytes("UTF-8")
            val full   = prefix ++ body ++ suffix
            val endCtx = Fixtures.idContextOf(full, r.id)
            // Yield between Header and Body so the intra-batch follower can grab rpcObjectSyncPipe(sem) first
            Stream.emit(ResponseFrame.Header(fs2.Chunk.array(prefix), Some(hCtx))) ++
              Stream.exec(headerEmitted.complete(()).void *> IO.sleep(40.millis)) ++
              Stream.emit(ResponseFrame.Body(fs2.Chunk.array(body))) ++
              Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(suffix), Some(endCtx)))
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, 30.seconds, "test-batch-dup-deadlock").use { cached =>
          val client = RemoteClient(cached)
          val batch  = RequestBody.multiple(
            NonEmptyList.of(mkJrpcRequest("getBlock", id = 1), mkJrpcRequest("getBlock", id = 2))
          )
          for r <- client.process(httpRequestOf(batch)).timeout(2.seconds)
          yield assertEquals(
            r,
            CompletedResponse(
              Status.Ok,
              HashSet(
                jsonResp(RequestID.Num(1), Json.fromString("x" * 64)),
                jsonResp(RequestID.Num(2), Json.fromString("x" * 64))
              )
            )
          )
        }
      yield ()
    }
  }

  test("external follower finishes cleanly when initiating batch client disconnects after ID-first Header") {
    import cats.effect.Deferred

    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { cache =>
      for
        headerSent     <- Deferred[IO, Unit]
        followerGotHdr <- Deferred[IO, Unit]
        batchCanceled  <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            Stream.emits(req.body.toList).flatMap { r =>
              val idVal = r.id match
                case RequestID.Num(v) => v.toString
                case RequestID.Txt(v) => s""""$v""""
              val prefix = s"""{"jsonrpc":"2.0","id":$idVal,"result":"""".getBytes("UTF-8")
              val hCtx   = Fixtures.idContextOf(prefix, r.id)
              val body   = ("y" * 64).getBytes("UTF-8")
              val suffix = """"}""".getBytes("UTF-8")
              val full   = prefix ++ body ++ suffix
              val endCtx = Fixtures.idContextOf(full, r.id)
              if r.method.value == "mA" then
                Stream.emit(ResponseFrame.Header(fs2.Chunk.array(prefix), Some(hCtx))) ++
                  Stream.exec(headerSent.complete(()).void *> followerGotHdr.get *> batchCanceled.get) ++
                  Stream.emit(ResponseFrame.Body(fs2.Chunk.array(body))) ++
                  Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(suffix), Some(endCtx)))
              else
                Stream.emit(ResponseFrame.Header(fs2.Chunk.array(prefix), Some(hCtx))) ++
                  Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(body ++ suffix), Some(endCtx)))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, 30.seconds, "test-batch-disconnect").use { cached =>
          val batch = RequestBody.multiple(
            NonEmptyList.of(mkJrpcRequest("mA", id = 1), mkJrpcRequest("mB", id = 2))
          )
          for
            fBatch <- cached(httpRequestOf(batch))
              .evalTap {
                case _: ResponseFrame.Header => followerGotHdr.get
                case _                       => IO.unit
              }
              .take(1)
              .compile
              .drain
              .start
            _         <- headerSent.get
            fFollower <- RemoteClient(new Remote:
              override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
                cached(req).evalTap {
                  case _: ResponseFrame.Header => followerGotHdr.complete(()).void
                  case _                       => IO.unit
                }
              override def healthCheck: Check = Check.always).process(httpRequestOf(mkJrpcRequest("mA", id = 99))).start
            _         <- fBatch.joinWithNever
            _         <- batchCanceled.complete(())
            rFollower <- fFollower.joinWithNever.timeout(3.seconds)
          yield assertEquals(
            rFollower,
            CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(99), Json.fromString("y" * 64))))
          )
        }
      yield ()
    }
  }

  test("single-request cache recheck failure after putIfAbsent cleans up reservation") {
    import cats.effect.Ref

    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { baseCache =>
      for
        getCalls <- Ref.of[IO, Int](0)
        flakyCache = new ResponseCache:
          def maxBytes: Long                                               = baseCache.maxBytes
          def get(key: ResponseCache.Key): IO[Option[ResponseCache.Entry]] =
            getCalls.updateAndGet(_ + 1).flatMap { n =>
              // 1st call: initial lookup (miss); 2nd call: post-putIfAbsent recheck (fails!)
              if n == 2 then IO.raiseError(new RuntimeException("boom"))
              else baseCache.get(key)
            }
          def put(
              key: ResponseCache.Key,
              bytes: Array[Byte],
              id: RequestID,
              bounds: (Int, Int),
              ttl: FiniteDuration,
              metadata: Option[fs2.Chunk[Byte]]
          ): IO[Unit]           = baseCache.put(key, bytes, id, bounds, ttl, metadata)
          def cleanUp: IO[Unit] = baseCache.cleanUp

        inner = CountingMock(AtomicInteger(0), 42)
        _ <- Cached.resource(inner, flakyCache, 30.seconds, "test-recheck-fail-single").use { cached =>
          val client = RemoteClient(cached)
          for
            r1 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).attempt
            _ = assert(r1.isLeft, s"expected first call to fail on flaky recheck, got $r1")
            // Second call must NOT hang on an orphaned reservation!
            r2 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 2))).timeout(2.seconds)
          yield assertEquals(r2, CompletedResponse.simpleMockWithID(RequestID.Num(2), 42))
        }
      yield ()
    }
  }

  test("batch cache recheck failure unwinds earlier reservations so subsequent requests do not hang") {
    import cats.effect.Ref

    ResponseCache.of(cacheDesc, "test", Meter.noop[IO]).use { baseCache =>
      for
        getCalls <- Ref.of[IO, Int](0)
        flakyCache = new ResponseCache:
          def maxBytes: Long                                               = baseCache.maxBytes
          def get(key: ResponseCache.Key): IO[Option[ResponseCache.Entry]] =
            getCalls.updateAndGet(_ + 1).flatMap { n =>
              // Calls 1 & 2: initial lookups for mA & mB; Call 3: recheck for mA (ok); Call 4: recheck for mB (fails!)
              if n == 4 then IO.raiseError(new RuntimeException("boom-batch"))
              else baseCache.get(key)
            }
          def put(
              key: ResponseCache.Key,
              bytes: Array[Byte],
              id: RequestID,
              bounds: (Int, Int),
              ttl: FiniteDuration,
              metadata: Option[fs2.Chunk[Byte]]
          ): IO[Unit]           = baseCache.put(key, bytes, id, bounds, ttl, metadata)
          def cleanUp: IO[Unit] = baseCache.cleanUp

        inner = CountingMock(AtomicInteger(0), 77)
        _ <- Cached.resource(inner, flakyCache, 30.seconds, "test-recheck-fail-batch").use { cached =>
          val client = RemoteClient(cached)
          val batch  = RequestBody.multiple(
            NonEmptyList.of(mkJrpcRequest("mA", id = 1), mkJrpcRequest("mB", id = 2))
          )
          for
            r1 <- client.process(httpRequestOf(batch)).attempt
            _ = assert(r1.isLeft, s"expected batch call to fail on flaky recheck, got $r1")
            // Subsequent requests for both mA and mB must NOT hang on orphaned reservations!
            rA <- client.process(httpRequestOf(mkJrpcRequest("mA", id = 3))).timeout(2.seconds)
            rB <- client.process(httpRequestOf(mkJrpcRequest("mB", id = 4))).timeout(2.seconds)
          yield
            assertEquals(rA, CompletedResponse.simpleMockWithID(RequestID.Num(3), 77))
            assertEquals(rB, CompletedResponse.simpleMockWithID(RequestID.Num(4), 77))
        }
      yield ()
    }
  }
}

object CachedTest:

  private def httpRequestOf(req: WireRequest): RPCRequest =
    RPCRequest(body = WireBody.Built(RequestBody.single(req)))

  private def httpRequestOf(body: RequestBody): RPCRequest =
    RPCRequest(body = WireBody.Built(body))

  private def jsonResp(id: RequestID, result: Json): Json =
    val idJson = id match
      case RequestID.Num(v) => v.asJson
      case RequestID.Txt(v) => v.asJson
    Json.obj("jsonrpc" -> "2.0".asJson, "id" -> idJson, "result" -> result)

  /**
   * Mock that always replies with the same `result`, counting how many times it was called.
   */
  case class CountingMock[A: io.circe.Encoder](counter: AtomicInteger, result: A) extends Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
        val frames = req.body.toList.map { r =>
          val bytes = jsonResp(r.id, result.asJson).noSpaces.getBytes("UTF-8")
          Fixtures.bodyEnd(bytes, r.id)
        }
        Stream.emits(frames)
      }
    override def healthCheck: Check = Check.always

  /**
   * Mock whose result is the request method name; counts each forwarded WireRequest.
   */
  case class CountingPerRequestMock(counter: AtomicInteger) extends Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      val frames = req.body.toList.map { r =>
        counter.incrementAndGet()
        val bytes = jsonResp(r.id, Json.fromString(r.method.value)).noSpaces.getBytes("UTF-8")
        Fixtures.bodyEnd(bytes, r.id)
      }
      Stream.emits(frames)
    override def healthCheck: Check = Check.always

  case class ErrorMock(counter: AtomicInteger) extends Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
        val frames = req.body.toList.map(r => ResponseFrame.lobsterErrorResponse(r.id, JrpcError(1, "fake", None)))
        Stream.emits(frames)
      }
    override def healthCheck: Check = Check.always

  /**
   * Mock that splits the JSON response across Header + Body + BodyEnd chunks.
   * The id field may land in any of the three chunks depending on response length.
   */
  case class MultiFrameMock(counter: AtomicInteger, result: Int) extends Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
        val frames = req.body.toList.flatMap { r =>
          val full  = jsonResp(r.id, result.asJson).noSpaces.getBytes("UTF-8")
          val third = full.length / 3
          val ctx   = Fixtures.idContextOf(full, r.id)
          List(
            ResponseFrame.Header(fs2.Chunk.array(full.take(third))),
            ResponseFrame.Body(fs2.Chunk.array(full.slice(third, third * 2))),
            ResponseFrame.BodyEnd(fs2.Chunk.array(full.drop(third * 2)), Some(ctx))
          )
        }
        Stream.emits(frames)
      }
    override def healthCheck: Check = Check.always

  /**
   * Mock that puts all bytes (including the id field) in the Header chunk; BodyEnd chunk is empty.
   */
  case class HeaderOnlyIdMock(counter: AtomicInteger, result: Int) extends Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
        val frames = req.body.toList.flatMap { r =>
          val full = jsonResp(r.id, result.asJson).noSpaces.getBytes("UTF-8")
          val ctx  = Fixtures.idContextOf(full, r.id)
          List(
            ResponseFrame.Header(fs2.Chunk.array(full)),
            ResponseFrame.BodyEnd(fs2.Chunk.empty, Some(ctx))
          )
        }
        Stream.emits(frames)
      }
    override def healthCheck: Check = Check.always

  /**
   * Mock where the `"id":N` token is deliberately split across two frames:
   * the key part `"id"` lands in the Header chunk and `:N,"result":...}` in BodyEnd.
   * This exercises the cross-frame id-splice path in [[Cached.synthesize]].
   */
  case class SplitIdMock(counter: AtomicInteger, result: Int) extends Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
        val frames = req.body.toList.flatMap { r =>
          val idValue = r.id match
            case RequestID.Num(v) => v.toString
            case RequestID.Txt(v) => s""""$v""""
          val headerBytes  = s"""{"jsonrpc":"2.0","id"""".getBytes("UTF-8")
          val bodyEndBytes = s""":$idValue,"result":$result}""".getBytes("UTF-8")
          val full         = headerBytes ++ bodyEndBytes
          val ctx          = Fixtures.idContextOf(full, r.id)
          List(
            ResponseFrame.Header(fs2.Chunk.array(headerBytes)),
            ResponseFrame.BodyEnd(fs2.Chunk.array(bodyEndBytes), Some(ctx))
          )
        }
        Stream.emits(frames)
      }
    override def healthCheck: Check = Check.always

  /**
   * Mock whose result is an array containing an object with the same "id" value.
   * Exercises the depth tracking for '['/']' pairs in id-context computation.
   */
  case class ResultArrayMock(counter: AtomicInteger) extends Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
        val frames = req.body.toList.map { r =>
          val idValue = r.id match
            case RequestID.Num(v) => v.toString
            case RequestID.Txt(v) => s""""$v""""
          val bytes = s"""{"jsonrpc":"2.0","result":[{"id":$idValue}],"id":$idValue}""".getBytes("UTF-8")
          Fixtures.bodyEnd(bytes, r.id)
        }
        Stream.emits(frames)
      }
    override def healthCheck: Check = Check.always

  /**
   * Mock whose result is the JSON string value `"\"}"` — an escaped quote followed by a
   * closing brace. Without escape tracking, the `\"` would prematurely close the string,
   * exposing `}` to the depth counter and corrupting it from 1 to 0.
   */
  case class EscapedStringResultMock(counter: AtomicInteger) extends Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
        val frames = req.body.toList.map { r =>
          val idValue = r.id match
            case RequestID.Num(v) => v.toString
            case RequestID.Txt(v) => s""""$v""""
          val bytes = s"""{"jsonrpc":"2.0","result":"\\"}","id":$idValue}""".getBytes("UTF-8")
          Fixtures.bodyEnd(bytes, r.id)
        }
        Stream.emits(frames)
      }
    override def healthCheck: Check = Check.always

  /**
   * Mock that returns JSON with "result" before "id", where the result object
   * also contains an "id" field with the same value as the top-level id.
   * Exercises the first-occurrence bug a naive id finder would hit: the inner "id":N appears
   * before the outer one, so depth-tracking is required to pick the correct field.
   */
  case class ResultBeforeIdMock(counter: AtomicInteger) extends Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
        val frames = req.body.toList.map { r =>
          val idValue = r.id match
            case RequestID.Num(v) => v.toString
            case RequestID.Txt(v) => s""""$v""""
          val bytes = s"""{"jsonrpc":"2.0","result":{"id":$idValue},"id":$idValue}""".getBytes("UTF-8")
          Fixtures.bodyEnd(bytes, r.id)
        }
        Stream.emits(frames)
      }
    override def healthCheck: Check = Check.always

  case object NotFoundRemote extends Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      Stream
        .emits(req.body.toList)
        .map(r => ResponseFrame.lobsterErrorResponse(r.id, JrpcErrors.internalError("not found")))
    override def healthCheck: Check = Check.always

  final class FakeTicker extends Ticker:
    private val nanos                    = AtomicLong(0L)
    override def read(): Long            = nanos.get()
    def advance(d: FiniteDuration): Unit = { val _ = nanos.addAndGet(d.toNanos) }
