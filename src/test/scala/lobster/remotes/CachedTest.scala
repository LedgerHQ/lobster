// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.syntax.all.*
import com.github.benmanes.caffeine.cache.Ticker
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import lobster.*
import lobster.Fixtures.*
import lobster.desc.StoreStrategyDesc
import lobster.remotes.CachedTest.*
import org.http4s.Status
import scala.collection.immutable.HashSet
import scala.concurrent.duration.*

class CachedTest extends munit.CatsEffectSuite {

  private val ttl       = 60.seconds
  private val cacheDesc = StoreStrategyDesc.Memory(maxBytes = 64L * 1024L)

  private def limit(bytes: Long): ResponseBufferLimit = ResponseBufferLimit.fromBytes(bytes).fold(fail(_), identity)

  private def memoryStore(desc: StoreStrategyDesc.Memory = cacheDesc, ticker: Ticker = Ticker.systemTicker()) =
    Memory.resource(desc, ticker).map(Store(_))

  private def countingWrites(underlying: StoreStrategy, puts: cats.effect.Ref[IO, Int]): Store =
    Store(new StoreStrategy:
      export underlying.getAll
      export underlying.healthCheck
      def put(key: Store.Key, response: StoredResponse): IO[Unit] =
        puts.update(_ + 1) *> underlying.put(key, response))

  private def withCached[A](mkInner: AtomicInteger => Remote)(body: (RemoteClient, AtomicInteger) => IO[A]): IO[A] =
    memoryStore().use { cache =>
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

  test("the response buffer limit can be smaller than the cache budget without truncating HTTP responses") {
    memoryStore().use { cache =>
      val calls = AtomicInteger(0)
      val req   = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))
      Cached.resource(CountingMock(calls, result = 42), cache, ttl, "test", bufferLimit = limit(1)).use { cached =>
        val client = RemoteClient(cached)
        for
          first  <- client.process(req)
          second <- client.process(req)
        yield
          assertEquals(first, CompletedResponse.simpleMockWithID(RequestID.Num(1), 42))
          assertEquals(second, first)
          assertEquals(calls.get(), 2)
      }
    }
  }

  test("a store hit above the response buffer limit falls back to the upstream") {
    memoryStore().use { cache =>
      val req     = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))
      val calls   = AtomicInteger(0)
      val warm    = Cached.resource(CountingMock(calls, result = 42), cache, ttl, "test")
      val limited = Cached.resource(CountingMock(calls, result = 99), cache, ttl, "test", bufferLimit = limit(1))
      for
        _        <- warm.use(c => RemoteClient(c).process(req))
        result   <- limited.use(c => RemoteClient(c).process(req))
        original <- warm.use(c => RemoteClient(c).process(req))
      yield
        assertEquals(result, CompletedResponse.simpleMockWithID(RequestID.Num(1), 99))
        assertEquals(original, CompletedResponse.simpleMockWithID(RequestID.Num(1), 42))
        assertEquals(calls.get(), 2)
    }
  }

  test("WebSocket replay uses the configured limit for an ID-last store hit above 64 MiB") {
    // Reuse the same whitespace chunk to exercise the byte count without allocating a 64 MiB payload.
    val padding = ResponseFrame.Body(Chunk.array(Array.fill(1024 * 1024)(' '.toByte)), IDContext.Pending)
    val header  = ResponseFrame.Header(Chunk.array("""{"result":42,""".getBytes("UTF-8")), IDContext.Pending)
    val offset  = header.byteSize + 64 * padding.byteSize
    val end     = ResponseFrame.BodyEnd(
      Chunk.array(""""id":0}""".getBytes("UTF-8")),
      IDContext(RequestID.Num(0), offset, offset + 6)
    )
    val store = new Remote:
      def healthCheck: Check                     = Check.always
      def apply(req: RPCRequest): ResponseStream = TestStream:
        Stream.emit(header) ++ Stream.emits(List.fill(64)(padding)) ++ Stream.emit(end)
    val calls = AtomicInteger(0)
    val size  = offset + end.byteSize
    val cache = Cached.resource(CountingMock(calls, 0), store, ttl, "lookup", bufferLimit = limit(size))
    (WsSession.make(), cache).tupled.use { (session, cached) =>
      for
        written <- IO.deferred[Unit]
        req = httpRequestOf(mkJrpcRequest("eth_blockNumber", 9)).copy(transport = Transport.Ws(session, written))
        replies <- cached(req).completions.compile.toList
      yield
        assertEquals(calls.get(), 0)
        assertEquals(
          replies,
          List(ResponseStream.Completion.Success(IDContext(RequestID.Num(9), offset, offset + 6), size.toLong))
        )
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

  test("Cached remotes with different names do not share entries") {
    memoryStore().use { cache =>
      val counter = AtomicInteger(0)
      val inner   = CountingMock(counter, result = 42)
      val req     = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))

      Cached.resource(inner, cache, ttl, "cache-a").both(Cached.resource(inner, cache, ttl, "cache-b")).use {
        case (cachedA, cachedB) =>
          for
            _ <- RemoteClient(cachedA).process(req)
            _ <- RemoteClient(cachedB).process(req)
          yield assertEquals(counter.get(), 2)
      }
    }
  }

  test("Cached remotes with the same name share entries, as two processes on one backend would") {
    memoryStore().use { cache =>
      val counter = AtomicInteger(0)
      val inner   = CountingMock(counter, result = 42)

      Cached.resource(inner, cache, ttl, "test").both(Cached.resource(inner, cache, ttl, "test")).use {
        case (podA, podB) =>
          for
            _   <- RemoteClient(podA).process(httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1)))
            res <- RemoteClient(podB).process(httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 2)))
          yield
            assertEquals(counter.get(), 1)
            assertEquals(res, CompletedResponse.simpleMockWithID(RequestID.Num(2), 42))
      }
    }
  }

  test("a batch served from cache takes a single lookup") {
    Memory.resource(cacheDesc).use { underlying =>
      val lookups = AtomicInteger(0)
      val spy     = new StoreStrategy:
        export underlying.healthCheck
        export underlying.put
        def getAll(keys: List[Store.Key]) = IO.delay(lookups.incrementAndGet()) *> underlying.getAll(keys)

      val counter = AtomicInteger(0)
      val batch   = httpRequestOf(
        RequestBody.multiple(NonEmptyList.of(1, 2, 3).map(i => mkJrpcRequest(s"method_$i", id = i)))
      )

      Cached.resource(CountingPerRequestMock(counter), Store(spy), ttl, "test").use { cached =>
        val client = RemoteClient(cached)
        for
          _   <- client.process(batch)
          _   <- IO.delay(lookups.set(0))
          res <- client.process(batch)
        yield
          assertEquals(counter.get(), 3)
          assertEquals(res.body.size, 3)
          assertEquals(lookups.get(), 1)
      }
    }
  }

  test("a cache that fails to read and write still serves requests from upstream") {
    val broken = new StoreStrategy:
      val healthCheck                                             = Check.always
      def getAll(keys: List[Store.Key])                           = IO.raiseError(RuntimeException("cache down"))
      def put(key: Store.Key, response: StoredResponse): IO[Unit] = IO.raiseError(RuntimeException("cache down"))

    val counter = AtomicInteger(0)
    Cached.resource(CountingMock(counter, result = 42), Store(broken), ttl, "test").use { cached =>
      val req = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))
      for
        r1 <- RemoteClient(cached).process(req)
        r2 <- RemoteClient(cached).process(req)
      yield
        assertEquals(counter.get(), 2)
        assertEquals(r1, CompletedResponse.simpleMockWithID(RequestID.Num(1), 42))
        assertEquals(r2, CompletedResponse.simpleMockWithID(RequestID.Num(1), 42))
    }
  }

  test("entries expire after ttl") {
    val ticker = FakeTicker()
    memoryStore(ticker = ticker).use { cache =>
      val counter = AtomicInteger(0)
      val inner   = CountingMock(counter, result = 42)
      val req     = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))

      Cached.resource(inner, cache, ttl = 30.seconds, name = "test").use { cached =>
        val client = RemoteClient(cached)
        for
          _ <- client.process(req)
          _ <- IO.delay(ticker.advance(31.seconds))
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
    memoryStore().use { cache =>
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
    val tinyDesc = StoreStrategyDesc.Memory(maxBytes = 8L)
    memoryStore(tinyDesc).use { cache =>
      val counter = AtomicInteger(0)
      val inner   = CountingMock(counter, result = "x".repeat(200))
      val req     = httpRequestOf(mkJrpcRequest("eth_blockNumber", id = 1))

      Cached.resource(inner, cache, ttl, "test").use { cached =>
        val client = RemoteClient(cached)
        for
          _ <- client.process(req)
          _ <- client.process(req)
        yield
          // every call hits the inner because nothing fits under the cap
          assertEquals(counter.get(), 2)
      }
    }
  }

  test("cache hit preserves BodyEnd metadata and matches params regardless of JSON object key order") {
    val meta = fs2.Chunk.array(""", "__metadata": {"__lobster_origin": "node1"}""".getBytes("UTF-8"))
    memoryStore().use { cache =>
      val counter = AtomicInteger(0)
      val inner   = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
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
            .encode(Shape.Single)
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

  test("a batch response larger than the store budget still routes and the next response is cached") {
    val capDesc = StoreStrategyDesc.Memory(maxBytes = 80L)
    memoryStore(capDesc).use { cache =>
      val counter = AtomicInteger(0)
      val bigBody = "x" * 120
      val inner   = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
            Stream.emits(req.body.toList).flatMap { r =>
              if r.method.value == "big" then
                val full = s"""{"jsonrpc":"2.0","id":${r.id.show},"result":"$bigBody"}""".getBytes("UTF-8")
                val ctx  = Fixtures.idContextOf(full, r.id)
                Stream(
                  ResponseFrame.Header(fs2.Chunk.array(full.take(40)), IDContext.Pending),
                  ResponseFrame.Body(fs2.Chunk.array(full.slice(40, 100)), IDContext.Pending),
                  ResponseFrame.BodyEnd(fs2.Chunk.array(full.drop(100)), ctx)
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
    memoryStore().use { cache =>
      val counter = AtomicInteger(0)
      val inner   = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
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

    Memory.resource(cacheDesc).use { underlying =>
      for
        puts    <- Ref.of[IO, Int](0)
        calls   <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        spyCache = countingWrites(underlying, puts)

        payload = "b" * 2048
        inner   = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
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

    Memory.resource(cacheDesc).use { underlying =>
      for
        puts      <- Ref.of[IO, Int](0)
        calls     <- Ref.of[IO, Int](0)
        firstSent <- Deferred[IO, Unit]
        release2  <- Deferred[IO, Unit]
        spyCache = countingWrites(underlying, puts)

        payload = "w" * 2048
        inner   = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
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
    memoryStore().use { cache =>
      for
        started    <- Deferred[IO, Unit]
        release    <- Deferred[IO, Unit]
        leaderDone <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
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
            fFollower <- cached(httpRequestOf(mkJrpcRequest("getBlock", id = 2))).testFrames.zipWithIndex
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

    Memory.resource(cacheDesc).use { underlying =>
      for
        puts      <- Ref.of[IO, Int](0)
        calls     <- Ref.of[IO, Int](0)
        started   <- Deferred[IO, Unit]
        release1  <- Deferred[IO, Unit]
        firstSent <- Deferred[IO, Unit]
        release2  <- Deferred[IO, Unit]
        spyCache = countingWrites(underlying, puts)

        payload = "c" * 2048
        inner   = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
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

    memoryStore().use { cache =>
      for
        calls   <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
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

  test("an ID-first follower gets the full response when it exceeds maxResponseBufferBytes") {
    import cats.effect.Deferred
    import cats.effect.Ref

    val smallCacheDesc = StoreStrategyDesc.Memory(maxBytes = 128L)
    memoryStore(smallCacheDesc).use { cache =>
      for
        calls          <- Ref.of[IO, Int](0)
        headerSent     <- Deferred[IO, Unit]
        followerJoined <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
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
              Stream.emit(ResponseFrame.Header(fs2.Chunk.array(prefix), hCtx)) ++
                Stream.exec(headerSent.complete(()).void *> followerJoined.get) ++
                Stream.emit(ResponseFrame.Body(fs2.Chunk.array(body1), IDContext.Pending)) ++
                Stream.emit(ResponseFrame.Body(fs2.Chunk.array(body2), IDContext.Pending)) ++
                Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(suffix), endCtx))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached
          .resource(inner, cache, 30.seconds, "test-overflow", bufferLimit = limit(smallCacheDesc.maxBytes))
          .use { cached =>
            val client   = RemoteClient(cached)
            val expected = "a" * 80 + "b" * 80
            for
              fLeader   <- client.process(httpRequestOf(mkJrpcRequest("getBlock", id = 1))).start
              _         <- headerSent.get
              fFollower <- RemoteClient(new Remote:
                override def apply(req: RPCRequest): ResponseStream = TestStream:
                  cached(req).testFrames.evalTap {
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

    memoryStore().use { cache =>
      for
        calls          <- Ref.of[IO, Int](0)
        bodyEmitted    <- Deferred[IO, Unit]
        releaseBodyEnd <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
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
              Stream.emit(ResponseFrame.Header(fs2.Chunk.array(header), IDContext.Pending)) ++
                Stream.emit(ResponseFrame.Body(fs2.Chunk.array(body), IDContext.Pending)) ++
                Stream.exec(bodyEmitted.complete(()).void *> releaseBodyEnd.get) ++
                Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(bodyEnd), endCtx))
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

    memoryStore().use { cache =>
      for
        calls          <- Ref.of[IO, Int](0)
        gotHeader      <- Deferred[IO, Unit]
        followerJoined <- Deferred[IO, Unit]
        chunksCount = 40 // Well above LeaderChannelCapacity = 16
        inner       = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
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
              Stream.emit(ResponseFrame.Header(fs2.Chunk.array(prefix), hCtx)) ++
                Stream.exec(followerJoined.get) ++
                Stream.emits(
                  List
                    .fill(chunksCount)(ResponseFrame.Body(fs2.Chunk.array(piece.getBytes("UTF-8")), IDContext.Pending))
                ) ++
                Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(suffix), endCtx))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, 30.seconds, "test-full-chan-disconnect").use { cached =>
          val client = RemoteClient(cached)
          for
            // Leader pulls Header, then pauses long enough for producer to fill leaderChan (16) and block on send, then cancels!
            fLeader <- cached(httpRequestOf(mkJrpcRequest("getBlock", id = 1))).testFrames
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

  test("invalid IDContext bounds are rejected from cache") {
    import cats.effect.Deferred
    import cats.effect.Ref

    memoryStore().use { cache =>
      for
        calls   <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            val r = req.body.values.head
            Stream.eval(calls.updateAndGet(_ + 1)).flatMap { n =>
              val bytes = jsonResp(r.id, n.asJson).noSpaces.getBytes("UTF-8")
              if n == 1 then
                val bogusCtx = IDContext(r.id, from = 0, to = bytes.length + 50) // Out of range!
                Stream.exec(started.complete(()).void *> release.get) ++
                  Stream.emit(ResponseFrame.Header(fs2.Chunk.empty, IDContext.Pending)) ++
                  Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(bytes), bogusCtx))
              else Stream.emit(Fixtures.bodyEnd(bytes, r.id))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, 30.seconds, "test-invalid-bounds").use { cached =>
          val client = RemoteClient(cached)
          for
            f1 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).start
            _  <- started.get
            f2 <- cached(httpRequestOf(mkJrpcRequest("getSlot", id = 2))).compile.toList.attempt.start
            _  <- IO.sleep(20.millis)
            _  <- release.complete(())
            r1 <- f1.joinWithNever
            r2 <- f2.joinWithNever
            // Next call must hit upstream because invalid bounds were not cached
            r3    <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 3)))
            count <- calls.get
          yield
            assertEquals(count, 2)
            assertEquals(r1, CompletedResponse.simpleMockWithID(RequestID.Num(1), 1))
            r2 match
              case Left(_: java.io.IOException) => ()
              case other                        => fail(s"expected IOException on invalid id bounds, got $other")
            assertEquals(r3, CompletedResponse.simpleMockWithID(RequestID.Num(3), 2))
        }
      yield ()
    }
  }

  test("cold concurrent batches and intra-batch duplicates deduplicate via shared flights") {
    import cats.effect.Deferred
    import cats.effect.Ref

    memoryStore().use { cache =>
      for
        upstreamItems <- Ref.of[IO, Int](0)
        started       <- Deferred[IO, Unit]
        release       <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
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

  test("an oversized intra-batch replay preserves the leader and fails only the duplicate without retrying") {
    val first     = mkJrpcRequest("getBlock", id = 1)
    val duplicate = mkJrpcRequest("getBlock", id = 2)
    val request   = httpRequestOf(RequestBody.multiple(NonEmptyList.of(first, duplicate)))
    val prefix    = """{"id":1,"result":""""
    val result    = "x" * 128
    memoryStore().use { cache =>
      for
        sent <- IO.ref(List.empty[RequestID])
        inner = new Remote:
          def healthCheck: Check                     = Check.always
          def apply(req: RPCRequest): ResponseStream =
            val parts = List(prefix, result, """"}""")
            val bytes = Stream.emits(parts).flatMap(s => Stream.chunk(Chunk.array(s.getBytes("UTF-8"))))
            sent.update(_ ++ req.body.toList.map(_.id)).thenRespond(ResponseStream.decode(bytes, Version.V2, None))
        replies <- Cached.resource(inner, cache, ttl, "test", bufferLimit = limit(32)).use { cached =>
          cached(request).completions.compile.toList
        }
        upstream <- sent.get
      yield
        assertEquals(upstream, List(first.id))
        assertEquals(
          replies.collect { case ResponseStream.Completion.Success(ctx: IDContext.Found, _) => ctx.value },
          List(first.id)
        )
        assertEquals(
          replies.collect { case ResponseStream.Completion.Failure(ctx: IDContext.Found, _) => ctx.value },
          List(duplicate.id)
        )
    }
  }

  test("intra-batch duplicate with multi-chunk ID-first response does not deadlock on output permit") {
    import cats.effect.Deferred

    memoryStore().use { cache =>
      for
        headerEmitted <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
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
            Stream.emit(ResponseFrame.Header(fs2.Chunk.array(prefix), hCtx)) ++
              Stream.exec(headerEmitted.complete(()).void *> IO.sleep(40.millis)) ++
              Stream.emit(ResponseFrame.Body(fs2.Chunk.array(body), IDContext.Pending)) ++
              Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(suffix), endCtx))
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

    memoryStore().use { cache =>
      for
        headerSent     <- Deferred[IO, Unit]
        followerGotHdr <- Deferred[IO, Unit]
        batchCanceled  <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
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
                Stream.emit(ResponseFrame.Header(fs2.Chunk.array(prefix), hCtx)) ++
                  Stream.exec(headerSent.complete(()).void *> followerGotHdr.get *> batchCanceled.get) ++
                  Stream.emit(ResponseFrame.Body(fs2.Chunk.array(body), IDContext.Pending)) ++
                  Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(suffix), endCtx))
              else
                Stream.emit(ResponseFrame.Header(fs2.Chunk.array(prefix), hCtx)) ++
                  Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(body ++ suffix), endCtx))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, 30.seconds, "test-batch-disconnect").use { cached =>
          val batch = RequestBody.multiple(
            NonEmptyList.of(mkJrpcRequest("mA", id = 1), mkJrpcRequest("mB", id = 2))
          )
          for
            fBatch <- cached(httpRequestOf(batch)).testFrames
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
              override def apply(req: RPCRequest): ResponseStream = TestStream:
                cached(req).testFrames.evalTap {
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

  private def failFirstRead(base: StoreStrategy): IO[Store] = IO.ref(true).map { first =>
    Store(new StoreStrategy:
      export base.healthCheck
      export base.put
      def getAll(keys: List[Store.Key]): IO[Map[Store.Key, Store.Entry]] =
        first.getAndSet(false).ifM(IO.raiseError(RuntimeException("read failed")), base.getAll(keys)))
  }

  test("a failed store lookup goes upstream and cleans up the reservation") {
    Memory.resource(cacheDesc).use { baseCache =>
      for
        flakyCache <- failFirstRead(baseCache)
        counter = AtomicInteger(0)
        inner   = CountingMock(counter, 42)
        _ <- Cached.resource(inner, flakyCache, 30.seconds, "test-read-fail-single").use { cached =>
          val client = RemoteClient(cached)
          for
            r1 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 1)))
            _ = assertEquals(r1, CompletedResponse.simpleMockWithID(RequestID.Num(1), 42))
            // Second call must NOT hang on an orphaned reservation!
            r2 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 2))).timeout(2.seconds)
          yield
            assertEquals(counter.get(), 1)
            assertEquals(r2, CompletedResponse.simpleMockWithID(RequestID.Num(2), 42))
        }
      yield ()
    }
  }

  test("a failed batch lookup goes upstream and leaves no reservation behind") {
    Memory.resource(cacheDesc).use { baseCache =>
      for
        flakyCache <- failFirstRead(baseCache)
        inner = CountingMock(AtomicInteger(0), 77)
        _ <- Cached.resource(inner, flakyCache, 30.seconds, "test-read-fail-batch").use { cached =>
          val client = RemoteClient(cached)
          val batch  = RequestBody.multiple(
            NonEmptyList.of(mkJrpcRequest("mA", id = 1), mkJrpcRequest("mB", id = 2))
          )
          for
            r1 <- client.process(httpRequestOf(batch))
            _ = assertEquals(r1.body, HashSet(1, 2).map(id => jsonResp(RequestID.Num(id), 77.asJson)))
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

  test("leader disconnect before TTFB with 0 followers cancels upstream immediately") {
    import cats.effect.Deferred

    memoryStore().use { cache =>
      for
        started  <- Deferred[IO, Unit]
        canceled <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            Stream.exec(started.complete(()).void *> IO.never.onCancel(canceled.complete(()).void))
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, ttl, "test-cancel-before-ttfb").use { cached =>
          for
            fiber <- cached(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).compile.drain.start
            _     <- started.get
            _     <- fiber.cancel
            _     <- canceled.get.timeout(2.seconds)
          yield ()
        }
      yield ()
    }
  }

  test("leader disconnect before TTFB when a follower is attached keeps upstream running and follower finishes") {
    import cats.effect.Deferred
    import cats.effect.Ref

    memoryStore().use { cache =>
      for
        calls    <- Ref.of[IO, Int](0)
        started  <- Deferred[IO, Unit]
        release  <- Deferred[IO, Unit]
        canceled <- Ref.of[IO, Boolean](false)
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            val r = req.body.values.head
            Stream.exec(
              calls.update(_ + 1) *> started.complete(()).void *> release.get.onCancel(canceled.set(true))
            ) ++ Stream.emit(Fixtures.bodyEnd(jsonResp(r.id, 42.asJson).noSpaces.getBytes("UTF-8"), r.id))
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, ttl, "test-cancel-with-follower").use { cached =>
          val client = RemoteClient(cached)
          for
            fLeader   <- cached(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).compile.drain.start
            _         <- started.get
            fFollower <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 2))).start
            // Give follower a chance to join before leader cancels; since upstream is gated on `release`,
            // if follower hadn't joined yet, leader cancel would cancel upstream and follower would call inner (calls == 2).
            _         <- IO.sleep(20.millis)
            _         <- fLeader.cancel
            _         <- release.complete(())
            rFollower <- fFollower.joinWithNever.timeout(2.seconds)
            wasCan    <- canceled.get
            callCount <- calls.get
          yield
            assert(!wasCan, "upstream must not be canceled while follower is attached")
            assertEquals(callCount, 1)
            assertEquals(rFollower, CompletedResponse.simpleMockWithID(RequestID.Num(2), 42))
        }
      yield ()
    }
  }

  test("the last disconnect cancels a blocked lookup and frees the key for the next read") {
    import cats.effect.Deferred
    import cats.effect.testkit.TestControl

    TestControl.executeEmbed(Memory.resource(cacheDesc).use { base =>
      for
        reading  <- Deferred[IO, Unit]
        canceled <- Deferred[IO, Unit]
        reads    <- IO.ref(0)
        store = new StoreStrategy:
          export base.healthCheck
          export base.put
          def getAll(keys: List[Store.Key]) = reads.getAndUpdate(_ + 1).flatMap {
            case 0 => (reading.complete(()) *> IO.never).onCancel(canceled.complete(()).void)
            case _ => base.getAll(keys)
          }
        _ <- Cached.resource(CountingMock(AtomicInteger(0), 42), Store(store), ttl, "cancel-read").use { cached =>
          val request = httpRequestOf(mkJrpcRequest("getSlot", id = 1))
          for
            _ <- cached(request).drain.background.use(_ => reading.get)
            _ <- canceled.get.timeout(2.seconds)
            // Let the producer's abort finalizer remove the reservation in virtual time.
            _ <- IO.sleep(1.millis)
            _ <- cached(request).drain
            n <- reads.get
          yield assertEquals(n, 2)
        }
      yield ()
    })
  }

  test("a batch lookup stays alive while one key still has a follower") {
    import cats.effect.Deferred
    import cats.effect.std.Supervisor
    import cats.effect.testkit.TestControl

    TestControl.executeEmbed(Memory.resource(cacheDesc).use { base =>
      for
        reading <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        reads   <- IO.ref(0)
        store = new StoreStrategy:
          export base.healthCheck
          export base.put
          def getAll(keys: List[Store.Key]) =
            reads.update(_ + 1) *> reading.complete(()) *> release.get *> base.getAll(keys)
        inner = CountingPerRequestMock(AtomicInteger(0))
        _ <- (Cached.resource(inner, Store(store), ttl, "keep-read"), Supervisor[IO]).tupled.use {
          (cached, supervisor) =>
            val first  = mkJrpcRequest("a", id = 1)
            val second = mkJrpcRequest("b", id = 2)
            val batch  = httpRequestOf(RequestBody.multiple(NonEmptyList.of(first, second)))
            for
              leader   <- supervisor.supervise(cached(batch).drain)
              _        <- reading.get
              follower <- supervisor.supervise(RemoteClient(cached).process(httpRequestOf(mkJrpcRequest("b", id = 3))))
              _        <- IO.sleep(1.millis) *> leader.cancel *> IO.sleep(1.millis)
              _        <- release.complete(())
              result   <- follower.joinWithNever.timeout(2.seconds)
              n        <- reads.get
            yield
              assertEquals(n, 1)
              assertEquals(result, CompletedResponse.simpleMockWithID(RequestID.Num(3), "b"))
        }
      yield ()
    })
  }

  test("canceling a follower during the shared store read leaves the leader running") {
    import cats.effect.Deferred
    import cats.effect.testkit.TestControl

    TestControl.executeEmbed(Memory.resource(cacheDesc).use { baseCache =>
      for
        reading <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        customCache = new StoreStrategy:
          export baseCache.healthCheck
          export baseCache.put
          def getAll(keys: List[Store.Key]) = reading.complete(()) *> release.get *> baseCache.getAll(keys)

        inner = CountingMock(AtomicInteger(0), 42)
        _ <- Cached.resource(inner, Store(customCache), ttl, "test-read-follower-cancel").use { cached =>
          val client = RemoteClient(cached)
          for
            fLeader   <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).start
            _         <- reading.get
            fFollower <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 2))).start
            // Virtual time only advances once the follower is waiting for the leader.
            _       <- IO.sleep(1.millis)
            _       <- fFollower.cancel
            _       <- release.complete(())
            rLeader <- fLeader.joinWithNever.timeout(2.seconds)
          yield assertEquals(rLeader, CompletedResponse.simpleMockWithID(RequestID.Num(1), 42))
        }
      yield ()
    })
  }

  test("a follower joining during a store hit gets its own ID from the same read") {
    import cats.effect.Deferred
    import cats.effect.Ref
    import cats.effect.testkit.TestControl

    TestControl.executeEmbed(Memory.resource(cacheDesc).use { baseCache =>
      for
        getCalls      <- Ref.of[IO, Int](0)
        upstreamCalls <- Ref.of[IO, Int](0)
        reading       <- Deferred[IO, Unit]
        populatedBytes = jsonResp(RequestID.Num(0), 99.asJson).noSpaces.getBytes("UTF-8")
        populatedCtx   = Fixtures.idContextOf(populatedBytes, RequestID.Num(0))
        entry          = Store.Entry(populatedBytes, (populatedCtx.from, populatedCtx.to))
        customCache    = new StoreStrategy:
          export baseCache.healthCheck
          export baseCache.put
          def getAll(keys: List[Store.Key]) =
            getCalls.update(_ + 1) *> reading.complete(()) *> IO.sleep(1.millis).as(Map(keys.head -> entry))

        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            Stream.eval(upstreamCalls.update(_ + 1)).flatMap(_ => Stream.empty)
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, Store(customCache), ttl, "test-complete-from-cache").use { cached =>
          val client = RemoteClient(cached)
          for
            fLeader   <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).start
            _         <- reading.get
            fFollower <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 2))).start
            rLeader   <- fLeader.joinWithNever.timeout(2.seconds)
            rFollower <- fFollower.joinWithNever.timeout(2.seconds)
            uCalls    <- upstreamCalls.get
            reads     <- getCalls.get
          yield
            assertEquals(reads, 1)
            assertEquals(uCalls, 0)
            assertEquals(rLeader, CompletedResponse.simpleMockWithID(RequestID.Num(1), 99))
            assertEquals(rFollower, CompletedResponse.simpleMockWithID(RequestID.Num(2), 99))
        }
      yield ()
    })
  }

  test("upstream stream terminating mid-object without BodyEnd raises IOException for initiator") {
    memoryStore().use { cache =>
      val inner = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          val prefix = """{"jsonrpc":"2.0","id":1,"result":"""".getBytes("UTF-8")
          val hCtx   = Fixtures.idContextOf(prefix, RequestID.Num(1))
          Stream(
            ResponseFrame.Header(fs2.Chunk.array(prefix), hCtx),
            ResponseFrame.Body(fs2.Chunk.array("truncated".getBytes("UTF-8")), IDContext.Pending)
          )
        override def healthCheck: Check = Check.always

      Cached.resource(inner, cache, ttl, "test-truncated-upstream").use { cached =>
        cached(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).compile.toList.attempt.map {
          case Left(_: java.io.IOException) => ()
          case other                        => fail(s"expected IOException, got $other")
        }
      }
    }
  }

  test("a coalesced HTTP error replays at the limit and isolates an oversized duplicate") {
    val error = ResponseFrame.lobsterErrorResponse(RequestID.Num(1), JrpcError(-32000, "boom", None))
    val inner = new Remote:
      def healthCheck: Check                     = Check.always
      def apply(req: RPCRequest): ResponseStream = TestStream(
        Stream(
          ResponseFrame.ErrorHeader(error.chunk.take(1), error.error),
          ResponseFrame.ErrorBody(error.chunk.drop(1).dropRight(1), error.error),
          error.copy(chunk = error.chunk.takeRight(1))
        )
      )

    val calls   = NonEmptyList.of(mkJrpcRequest("getSlot", id = 1), mkJrpcRequest("getSlot", id = 2))
    val request = httpRequestOf(RequestBody.multiple(calls))
    memoryStore().use { cache =>
      def run(bytes: Long) =
        Cached.resource(inner, cache, ttl, "test", bufferLimit = limit(bytes)).use { cached =>
          cached(request).completions
            .collect { case ResponseStream.Completion.Failure(ctx: IDContext.Found, err) =>
              ctx.value -> err
            }
            .compile
            .toList
        }

      for
        exact <- run(error.byteSize)
        over  <- run(error.byteSize - 1L)
      yield
        assertEquals(exact, calls.toList.map(_.id -> error.error))
        assertEquals(over.map(_._1), calls.toList.map(_.id))
        assertEquals(over.head._2, error.error)
        assert(over.last._2.message.exists(_.contains("maxResponseBufferBytes")))
    }
  }

  test("single request multi-frame RPC error delivers error with each caller's ID, not cached") {
    import cats.effect.Deferred
    import cats.effect.Ref

    memoryStore().use { cache =>
      for
        calls   <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        errCtx = ErrorContext(ErrorSource.Node, Some(-32000), Some("boom"))
        inner  = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            val r = req.body.values.head
            Stream.eval(calls.updateAndGet(_ + 1)).flatMap { n =>
              if n == 1 then
                val e0    = s"""{"jsonrpc":"2.0","id":${r.id.show},"error":{"code":-32000,"""
                val e1    = """"message":"boom""""
                val e2    = """}}"""
                val idCtx = Fixtures.idContextOf((e0 + e1 + e2).getBytes("UTF-8"), r.id)
                Stream.exec(started.complete(()).void *> release.get) ++ Stream(
                  ResponseFrame.ErrorHeader(fs2.Chunk.array(e0.getBytes("UTF-8")), errCtx),
                  ResponseFrame.ErrorBody(fs2.Chunk.array(e1.getBytes("UTF-8")), errCtx),
                  ResponseFrame.ErrorBodyEnd(fs2.Chunk.array(e2.getBytes("UTF-8")), idCtx, errCtx)
                )
              else
                val ok = jsonResp(r.id, "recovered".asJson).noSpaces.getBytes("UTF-8")
                Stream.emit(Fixtures.bodyEnd(ok, r.id))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, ttl, "test-multiframe-error").use { cached =>
          val client = RemoteClient(cached)
          for
            f1 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).start
            _  <- started.get
            f2 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 2))).start
            _  <- IO.sleep(20.millis)
            _  <- release.complete(())
            r1 <- f1.joinWithNever
            r2 <- f2.joinWithNever
            c1 <- calls.get
            r3 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 3)))
            c2 <- calls.get
          yield
            assertEquals(c1, 1)
            assertEquals(c2, 2)
            assertEquals(r1.body.head.hcursor.downField("error").get[Int]("code"), Right(-32000))
            assertEquals(r1.body.head.hcursor.get[Int]("id"), Right(1))
            assertEquals(r2.body.head.hcursor.downField("error").get[Int]("code"), Right(-32000))
            assertEquals(r2.body.head.hcursor.get[Int]("id"), Right(2))
            assertEquals(
              r3,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(3), Json.fromString("recovered"))))
            )
        }
      yield ()
    }
  }

  test("single request upstream exception before TTFB and mid-stream propagates accurately") {
    import cats.effect.Deferred
    import cats.effect.Ref

    val boom = new RuntimeException("upstream-fail")

    memoryStore().use { cache =>
      for
        calls      <- Ref.of[IO, Int](0)
        hdrEmitted <- Deferred[IO, Unit]
        folGotHdr  <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            val r = req.body.values.head
            Stream.eval(calls.updateAndGet(_ + 1)).flatMap {
              case 1 => Stream.raiseError[IO](boom)
              case 2 =>
                val prefix = s"""{"jsonrpc":"2.0","id":${r.id.show},"result":"""".getBytes("UTF-8")
                val hCtx   = Fixtures.idContextOf(prefix, r.id)
                Stream.emit(ResponseFrame.Header(fs2.Chunk.array(prefix), hCtx)) ++
                  Stream.exec(hdrEmitted.complete(()).void *> folGotHdr.get) ++
                  Stream.raiseError[IO](boom)
              case _ =>
                Stream.emit(Fixtures.bodyEnd(jsonResp(r.id, 1.asJson).noSpaces.getBytes("UTF-8"), r.id))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, ttl, "test-upstream-exception").use { cached =>
          for
            // 1. Before TTFB
            r1 <- cached(httpRequestOf(mkJrpcRequest("m1", id = 1))).compile.toList.attempt
            _ = assertEquals(r1, Left(boom))
            // 2. Mid-stream after ID-first Header with active follower
            fLeader <- cached(httpRequestOf(mkJrpcRequest("m2", id = 10))).compile.toList.attempt.start
            _       <- hdrEmitted.get
            fFol    <- cached(httpRequestOf(mkJrpcRequest("m2", id = 11))).testFrames
              .evalTap {
                case _: ResponseFrame.Header => folGotHdr.complete(()).void
                case _                       => IO.unit
              }
              .compile
              .toList
              .attempt
              .start
            rLeader <- fLeader.joinWithNever
            rFol    <- fFol.joinWithNever
          yield
            assertEquals(rLeader, Left(boom))
            assertEquals(rFol, Left(boom))
        }
      yield ()
    }
  }

  test("intra-batch duplicate cache keys with multi-chunk ID-last response does not deadlock") {
    memoryStore().use { cache =>
      val inner = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          val r      = req.body.values.head
          val header = """{"jsonrpc":"2.0","result":"""".getBytes("UTF-8")
          val body   = ("z" * 64).getBytes("UTF-8")
          val end    = s"""","id":${r.id.show}}""".getBytes("UTF-8")
          val endCtx = Fixtures.idContextOf(header ++ body ++ end, r.id)
          Stream(
            ResponseFrame.Header(fs2.Chunk.array(header), IDContext.Pending),
            ResponseFrame.Body(fs2.Chunk.array(body), IDContext.Pending),
            ResponseFrame.BodyEnd(fs2.Chunk.array(end), endCtx)
          )
        override def healthCheck: Check = Check.always

      Cached.resource(inner, cache, ttl, "test-batch-dup-id-last").use { cached =>
        val client = RemoteClient(cached)
        val batch  = RequestBody.multiple(
          NonEmptyList.of(mkJrpcRequest("getBlock", id = 1), mkJrpcRequest("getBlock", id = 2))
        )
        client.process(httpRequestOf(batch)).timeout(2.seconds).map { r =>
          assertEquals(
            r,
            CompletedResponse(
              Status.Ok,
              HashSet(
                jsonResp(RequestID.Num(1), Json.fromString("z" * 64)),
                jsonResp(RequestID.Num(2), Json.fromString("z" * 64))
              )
            )
          )
        }
      }
    }
  }

  test("concurrent overlapping cold batches with ID-first and ID-last multi-chunk responses coalesce cleanly") {
    import cats.effect.Deferred
    import cats.effect.Ref

    memoryStore().use { cache =>
      for
        upstreamItems <- Ref.of[IO, Int](0)
        started       <- Deferred[IO, Unit]
        release       <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            Stream.eval(upstreamItems.update(_ + req.body.values.size)).flatMap { _ =>
              Stream.exec(started.complete(()).void *> release.get) ++
                Stream.emits(req.body.toList).flatMap { r =>
                  if r.method.value == "idFirst" then
                    val h    = s"""{"jsonrpc":"2.0","id":${r.id.show},"result":"""".getBytes("UTF-8")
                    val b    = "first-body".getBytes("UTF-8")
                    val e    = """"}""".getBytes("UTF-8")
                    val hCtx = Fixtures.idContextOf(h, r.id)
                    val eCtx = Fixtures.idContextOf(h ++ b ++ e, r.id)
                    Stream(
                      ResponseFrame.Header(fs2.Chunk.array(h), hCtx),
                      ResponseFrame.Body(fs2.Chunk.array(b), IDContext.Pending),
                      ResponseFrame.BodyEnd(fs2.Chunk.array(e), eCtx)
                    )
                  else
                    val h    = """{"jsonrpc":"2.0","result":"""".getBytes("UTF-8")
                    val b    = "last-body".getBytes("UTF-8")
                    val e    = s"""","id":${r.id.show}}""".getBytes("UTF-8")
                    val eCtx = Fixtures.idContextOf(h ++ b ++ e, r.id)
                    Stream(
                      ResponseFrame.Header(fs2.Chunk.array(h), IDContext.Pending),
                      ResponseFrame.Body(fs2.Chunk.array(b), IDContext.Pending),
                      ResponseFrame.BodyEnd(fs2.Chunk.array(e), eCtx)
                    )
                }
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, ttl, "test-overlapping-multichunk-batches").use { cached =>
          val client = RemoteClient(cached)
          val b1     =
            RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("idFirst", id = 1), mkJrpcRequest("idLast", id = 2)))
          val b2 =
            RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("idFirst", id = 10), mkJrpcRequest("idLast", id = 11)))
          for
            f1    <- client.process(httpRequestOf(b1)).start
            _     <- started.get
            f2    <- client.process(httpRequestOf(b2)).start
            _     <- IO.sleep(20.millis)
            _     <- release.complete(())
            r1    <- f1.joinWithNever.timeout(2.seconds)
            r2    <- f2.joinWithNever.timeout(2.seconds)
            count <- upstreamItems.get
          yield
            assertEquals(count, 2)
            assertEquals(
              r1,
              CompletedResponse(
                Status.Ok,
                HashSet(
                  jsonResp(RequestID.Num(1), Json.fromString("first-body")),
                  jsonResp(RequestID.Num(2), Json.fromString("last-body"))
                )
              )
            )
            assertEquals(
              r2,
              CompletedResponse(
                Status.Ok,
                HashSet(
                  jsonResp(RequestID.Num(10), Json.fromString("first-body")),
                  jsonResp(RequestID.Num(11), Json.fromString("last-body"))
                )
              )
            )
        }
      yield ()
    }
  }

  test("batch client disconnects before TTFB with 0 external followers cancels upstream batch fiber") {
    import cats.effect.Deferred

    memoryStore().use { cache =>
      for
        started  <- Deferred[IO, Unit]
        canceled <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            Stream.exec(started.complete(()).void *> IO.never.onCancel(canceled.complete(()).void))
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, ttl, "test-batch-cancel-before-ttfb").use { cached =>
          val batch = RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("mA", id = 1), mkJrpcRequest("mB", id = 2)))
          for
            fiber <- cached(httpRequestOf(batch)).compile.drain.start
            _     <- started.get
            _     <- fiber.cancel
            _     <- canceled.get.timeout(2.seconds)
          yield ()
        }
      yield ()
    }
  }

  test("batch direct-passthrough item returning an error response AND an oversized response emits full responses") {
    import cats.effect.Deferred
    import cats.effect.Ref

    // Tiny maxBytes so the first request overflows into Status.Overflowed (causing a concurrent batch
    // item for the same key to get Slot.Fallback when subscribeResource returns false!)
    val smallDesc = StoreStrategyDesc.Memory(maxBytes = 80L)
    memoryStore(smallDesc).use { cache =>
      for
        calls          <- Ref.of[IO, Int](0)
        overflowedOnce <- Deferred[IO, Unit]
        releaseFirst   <- Deferred[IO, Unit]
        errCtx     = ErrorContext(ErrorSource.Node, Some(-32001), Some("fallback-err"))
        bigPayload = "p" * 120
        inner      = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            Stream.eval(calls.updateAndGet(_ + 1)).flatMap {
              case 1 =>
                // First single request for "mBig" overflows on Header (remains in-flight until releaseFirst)
                val r    = req.body.values.head
                val h    = s"""{"jsonrpc":"2.0","id":${r.id.show},"result":"$bigPayload""".getBytes("UTF-8")
                val e    = """"}""".getBytes("UTF-8")
                val hCtx = Fixtures.idContextOf(h, r.id)
                val eCtx = Fixtures.idContextOf(h ++ e, r.id)
                Stream.emit(ResponseFrame.Header(fs2.Chunk.array(h), hCtx)) ++
                  Stream.exec(overflowedOnce.complete(()).void *> releaseFirst.get) ++
                  Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(e), eCtx))
              case 2 =>
                // Second single request for "mErr" enters ErrorStreaming on ErrorHeader
                val r     = req.body.values.head
                val e0    = s"""{"jsonrpc":"2.0","id":${r.id.show},"error":{"code":-32001,"""
                val e1    = """"message":"fallback-err""""
                val e2    = """}}"""
                val idCtx = Fixtures.idContextOf((e0 + e1 + e2).getBytes("UTF-8"), r.id)
                Stream.emit(ResponseFrame.ErrorHeader(fs2.Chunk.array(e0.getBytes("UTF-8")), errCtx)) ++
                  Stream.exec(releaseFirst.get) ++
                  Stream.emit(ResponseFrame.ErrorBody(fs2.Chunk.array(e1.getBytes("UTF-8")), errCtx)) ++
                  Stream.emit(ResponseFrame.ErrorBodyEnd(fs2.Chunk.array(e2.getBytes("UTF-8")), idCtx, errCtx))
              case _ =>
                // Batch call: both mBig (oversized) and mErr (multi-frame error) are Slot.Fallback or Slot.Leader!
                Stream.emits(req.body.toList).flatMap { r =>
                  if r.method.value == "mBig" then
                    val h    = s"""{"jsonrpc":"2.0","id":${r.id.show},"result":"""".getBytes("UTF-8")
                    val b    = bigPayload.getBytes("UTF-8")
                    val e    = """"}""".getBytes("UTF-8")
                    val hCtx = Fixtures.idContextOf(h, r.id)
                    val eCtx = Fixtures.idContextOf(h ++ b ++ e, r.id)
                    Stream(
                      ResponseFrame.Header(fs2.Chunk.array(h), hCtx),
                      ResponseFrame.Body(fs2.Chunk.array(b), IDContext.Pending),
                      ResponseFrame.BodyEnd(fs2.Chunk.array(e), eCtx)
                    )
                  else
                    val e0    = s"""{"jsonrpc":"2.0","id":${r.id.show},"error":{"code":-32001,"""
                    val e1    = """"message":"fallback-err""""
                    val e2    = """}}"""
                    val idCtx = Fixtures.idContextOf((e0 + e1 + e2).getBytes("UTF-8"), r.id)
                    Stream(
                      ResponseFrame.ErrorHeader(fs2.Chunk.array(e0.getBytes("UTF-8")), errCtx),
                      ResponseFrame.ErrorBody(fs2.Chunk.array(e1.getBytes("UTF-8")), errCtx),
                      ResponseFrame.ErrorBodyEnd(fs2.Chunk.array(e2.getBytes("UTF-8")), idCtx, errCtx)
                    )
                }
            }
          override def healthCheck: Check = Check.always

        // Force Slot.Fallback deterministically by having a slow cache that causes subscribeResource to race
        // with an already-overflowed entry. In Cached,
        // once an entry overflows, onRemove removes it from inFlight. To deterministically hit Slot.Fallback
        // we race acquireSlot with an entry still in inFlight that is non-Filling, OR test via an entry
        // that transitions during subscribeResource. Let's test BOTH:
        // (a) racing batch against in-flight overflow/error, and
        // (b) below test specifically exercising batch error > maxBytes.
        _ <- Cached.resource(inner, cache, ttl, "test-batch-fallback", bufferLimit = limit(smallDesc.maxBytes)).use {
          cached =>
            val client = RemoteClient(cached)
            for
              f1 <- client.process(httpRequestOf(mkJrpcRequest("mBig", id = 1))).start
              _  <- overflowedOnce.get
              f2 <- client.process(httpRequestOf(mkJrpcRequest("mErr", id = 2))).start
              _  <- IO.sleep(20.millis)
              batch = RequestBody.multiple(
                NonEmptyList.of(mkJrpcRequest("mBig", id = 10), mkJrpcRequest("mErr", id = 11))
              )
              rBatch <- client.process(httpRequestOf(batch)).timeout(2.seconds)
              _      <- releaseFirst.complete(())
              _      <- f1.joinWithNever
              _      <- f2.joinWithNever
            yield
              assertEquals(rBatch.body.size, 2)
              assert(
                rBatch.body.exists(j =>
                  j.hcursor.get[Int]("id") == Right(10) && j.hcursor.get[String]("result") == Right(bigPayload)
                )
              )
              assert(
                rBatch.body.exists(j =>
                  j.hcursor.get[Int]("id") == Right(11) && j.hcursor.downField("error").get[Int]("code") == Right(
                    -32001
                  )
                )
              )
        }
      yield ()
    }
  }

  test(
    "batch error response larger than maxBytes (ErrorHeader + ErrorBody + ErrorBodyEnd) emits full error without headless truncation"
  ) {
    val smallDesc = StoreStrategyDesc.Memory(maxBytes = 64L)
    memoryStore(smallDesc).use { cache =>
      val errCtx = ErrorContext(ErrorSource.Node, Some(-32000), Some("huge error"))
      val bigMsg = "e" * 120
      val inner  = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream.emits(req.body.toList).flatMap { r =>
            if r.method.value == "bigErr" then
              val e0    = s"""{"jsonrpc":"2.0","error":{"code":-32000,"message":""""
              val e1    = s"""$bigMsg"}"""
              val e2    = s""","id":${r.id.show}}"""
              val idCtx = Fixtures.idContextOf((e0 + e1 + e2).getBytes("UTF-8"), r.id)
              Stream(
                ResponseFrame.ErrorHeader(fs2.Chunk.array(e0.getBytes("UTF-8")), errCtx),
                ResponseFrame.ErrorBody(fs2.Chunk.array(e1.getBytes("UTF-8")), errCtx),
                ResponseFrame.ErrorBodyEnd(fs2.Chunk.array(e2.getBytes("UTF-8")), idCtx, errCtx)
              )
            else Stream.emit(Fixtures.bodyEnd(jsonResp(r.id, 1.asJson).noSpaces.getBytes("UTF-8"), r.id))
          }
        override def healthCheck: Check = Check.always

      val batch   = RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("bigErr", id = 1), mkJrpcRequest("ok", id = 2)))
      val limited = Cached.resource(inner, cache, ttl, "limited", bufferLimit = limit(64))
      limited.use { cached =>
        cached(httpRequestOf(batch)).drain.attempt.timeout(2.seconds).map { outcome =>
          assert(outcome.left.exists(_.getMessage.contains("buffered batch error exceeded maxBufferBytes=64")))
        }
      } *> Cached.resource(inner, cache, ttl, "test-batch-big-error").use { cached =>
        val client = RemoteClient(cached)
        client.process(httpRequestOf(batch)).timeout(2.seconds).map { res =>
          assertEquals(res.body.size, 2)
          assert(
            res.body.exists(j =>
              j.hcursor.get[Int]("id") == Right(1) &&
                j.hcursor.downField("error").get[String]("message") == Right(bigMsg)
            )
          )
          assert(res.body.exists(j => j.hcursor.get[Int]("id") == Right(2) && j.hcursor.get[Int]("result") == Right(1)))
        }
      }
    }
  }

  test("batch client disconnects before TTFB while an external follower is attached keeps upstream running") {
    import cats.effect.Deferred
    import cats.effect.Ref

    memoryStore().use { cache =>
      for
        started  <- Deferred[IO, Unit]
        release  <- Deferred[IO, Unit]
        canceled <- Ref.of[IO, Boolean](false)
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            Stream.exec(started.complete(()).void *> release.get.onCancel(canceled.set(true))) ++
              Stream.emits(req.body.toList.map { r =>
                Fixtures.bodyEnd(jsonResp(r.id, Json.fromString(r.method.value)).noSpaces.getBytes("UTF-8"), r.id)
              })
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, ttl, "test-batch-cancel-with-ext-follower").use { cached =>
          val client = RemoteClient(cached)
          val batch  = RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("mA", id = 1), mkJrpcRequest("mB", id = 2)))
          for
            fBatch <- cached(httpRequestOf(batch)).compile.drain.start
            _      <- started.get
            fFol   <- client.process(httpRequestOf(mkJrpcRequest("mA", id = 99))).start
            _      <- IO.sleep(20.millis)
            _      <- fBatch.cancel
            _      <- release.complete(())
            rFol   <- fFol.joinWithNever.timeout(2.seconds)
            wasCan <- canceled.get
          yield
            assert(!wasCan, "batch upstream must not be canceled while external follower is attached")
            assertEquals(
              rFol,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(99), Json.fromString("mA"))))
            )
        }
      yield ()
    }
  }

  test("oversized Header and BodyEnd skip storage; only the rewrite budget limits the ID-last follower") {
    import cats.effect.Deferred
    import cats.effect.Ref
    import cats.effect.std.Supervisor
    import cats.effect.testkit.TestControl

    val smallDesc         = StoreStrategyDesc.Memory(maxBytes = 80L)
    val bigPayload        = "q" * 100
    def expected(id: Int) =
      CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(id), Json.fromString(bigPayload))))
    def check(bufferLimit: ResponseBufferLimit) = TestControl.executeEmbed(memoryStore(smallDesc).use { cache =>
      for
        calls   <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            val r = req.body.values.head
            Stream.eval(calls.updateAndGet(_ + 1)).flatMap { n =>
              if r.method.value == "bigHeader" then
                val h    = s"""{"jsonrpc":"2.0","result":"$bigPayload",""".getBytes("UTF-8")
                val e    = s""""id":${r.id.show}}""".getBytes("UTF-8")
                val eCtx = Fixtures.idContextOf(h ++ e, r.id)
                val gate = if n == 1 then Stream.exec(started.complete(()).void *> release.get) else Stream.empty
                gate ++ Stream(
                  ResponseFrame.Header(fs2.Chunk.array(h), IDContext.Pending),
                  ResponseFrame.BodyEnd(fs2.Chunk.array(e), eCtx)
                )
              else
                val h    = """{"jsonrpc":"2.0","result":"""".getBytes("UTF-8")
                val e    = s"""$bigPayload","id":${r.id.show}}""".getBytes("UTF-8")
                val eCtx = Fixtures.idContextOf(h ++ e, r.id)
                Stream(
                  ResponseFrame.Header(fs2.Chunk.array(h), IDContext.Pending),
                  ResponseFrame.BodyEnd(fs2.Chunk.array(e), eCtx)
                )
            }
          override def healthCheck: Check = Check.always

        resource = Cached.resource(inner, cache, ttl, "test-single-oversized-variants", bufferLimit = bufferLimit)
        follower <- (resource, Supervisor[IO]).tupled.use { (cached, supervisor) =>
          val client = RemoteClient(cached)
          for
            // 1. Oversized Header ID-last with concurrent follower
            f1 <- supervisor.supervise(client.process(httpRequestOf(mkJrpcRequest("bigHeader", id = 1))))
            _  <- started.get
            f2 <- supervisor.supervise(client.process(httpRequestOf(mkJrpcRequest("bigHeader", id = 2))).attempt)
            _  <- IO.sleep(1.millis)
            _  <- release.complete(())
            r1 <- f1.joinWithNever
            r2 <- f2.joinWithNever
            // 2. Oversized Header with 0 followers (must miss cache -> calls == 2)
            r3 <- client.process(httpRequestOf(mkJrpcRequest("bigHeader", id = 3)))
            // 3. Oversized BodyEnd with 0 followers (calls == 3), followed by another call (calls == 4)
            r4  <- client.process(httpRequestOf(mkJrpcRequest("bigEnd", id = 4)))
            r5  <- client.process(httpRequestOf(mkJrpcRequest("bigEnd", id = 5)))
            cnt <- calls.get
          yield
            assertEquals(cnt, 4)
            assertEquals(r1, expected(1))
            assertEquals(r3, expected(3))
            assertEquals(r4, expected(4))
            assertEquals(r5, expected(5))
            r2
        }
      yield follower
    })
    for
      within <- check(ResponseBufferLimit.default)
      over   <- check(limit(smallDesc.maxBytes))
    yield
      assertEquals(within, Right(expected(2)))
      assert(over.left.exists {
        case e: java.io.IOException => e.getMessage.contains(s"maxResponseBufferBytes=${smallDesc.maxBytes}")
        case _                      => false
      })
  }

  test(
    "batch direct-passthrough race with ttl=0s returning oversized Body and multi-frame error emits full responses"
  ) {
    val smallDesc  = StoreStrategyDesc.Memory(maxBytes = 80L)
    val errCtx     = ErrorContext(ErrorSource.Node, Some(-32005), Some("race-err"))
    val bigPayload = "r" * 120

    memoryStore(smallDesc).use { cache =>
      val inner = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream.emits(req.body.toList).flatMap { r =>
            if r.method.value == "raceBig" then
              val h    = s"""{"jsonrpc":"2.0","id":${r.id.show},"result":"""".getBytes("UTF-8")
              val b    = bigPayload.getBytes("UTF-8")
              val e    = """"}""".getBytes("UTF-8")
              val hCtx = Fixtures.idContextOf(h, r.id)
              val eCtx = Fixtures.idContextOf(h ++ b ++ e, r.id)
              Stream(
                ResponseFrame.Header(fs2.Chunk.array(h), hCtx),
                ResponseFrame.Body(fs2.Chunk.array(b), IDContext.Pending),
                ResponseFrame.BodyEnd(fs2.Chunk.array(e), eCtx)
              )
            else
              val e0    = s"""{"jsonrpc":"2.0","id":${r.id.show},"error":{"code":-32005,"""
              val e1    = """"message":"race-err""""
              val e2    = """}}"""
              val idCtx = Fixtures.idContextOf((e0 + e1 + e2).getBytes("UTF-8"), r.id)
              Stream(
                ResponseFrame.ErrorHeader(fs2.Chunk.array(e0.getBytes("UTF-8")), errCtx),
                ResponseFrame.ErrorBody(fs2.Chunk.array(e1.getBytes("UTF-8")), errCtx),
                ResponseFrame.ErrorBodyEnd(fs2.Chunk.array(e2.getBytes("UTF-8")), idCtx, errCtx)
              )
          }
        override def healthCheck: Check = Check.always

      Cached
        .resource(inner, cache, 0.seconds, "test-batch-fallback-race", bufferLimit = limit(smallDesc.maxBytes))
        .use { cached =>
          val client = RemoteClient(cached)
          val batch  =
            RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("raceBig", id = 10), mkJrpcRequest("raceErr", id = 11)))
          // Run concurrent single + batch waves so batch items repeatedly hit Slot.Fallback against completing/errored entries
          (1 to 25).toList.traverse_ { i =>
            (
              client.process(httpRequestOf(mkJrpcRequest("raceBig", id = i * 10 + 1))),
              client.process(httpRequestOf(mkJrpcRequest("raceErr", id = i * 10 + 2))),
              client.process(httpRequestOf(batch))
            ).parTupled.map { case (_, _, rBatch) =>
              assertEquals(rBatch.body.size, 2)
              assert(
                rBatch.body.exists(j =>
                  j.hcursor.get[Int]("id") == Right(10) && j.hcursor.get[String]("result") == Right(bigPayload)
                )
              )
              assert(
                rBatch.body.exists(j =>
                  j.hcursor.get[Int]("id") == Right(11) && j.hcursor.downField("error").get[Int]("code") == Right(
                    -32005
                  )
                )
              )
            }
          }
        }
    }
  }

  test("follower joining mid-stream after Body with ID split across 3 frames coalesces cleanly") {
    import cats.effect.Deferred
    import cats.effect.Ref

    memoryStore().use { cache =>
      for
        calls    <- Ref.of[IO, Int](0)
        bodySent <- Deferred[IO, Unit]
        release  <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            val r    = req.body.values.head
            val f0   = """{"jsonrpc":"2.0","result":"split3","i""".getBytes("UTF-8")
            val f1   = """d":""".getBytes("UTF-8")
            val f2   = s"""${r.id.show}}""".getBytes("UTF-8")
            val full = f0 ++ f1 ++ f2
            val ctx  = Fixtures.idContextOf(full, r.id)
            Stream.eval(calls.update(_ + 1)).flatMap { _ =>
              Stream.emit(ResponseFrame.Header(fs2.Chunk.array(f0), IDContext.Pending)) ++
                Stream.emit(ResponseFrame.Body(fs2.Chunk.array(f1), IDContext.Pending)) ++
                Stream.exec(bodySent.complete(()).void *> release.get) ++
                Stream.emit(ResponseFrame.BodyEnd(fs2.Chunk.array(f2), ctx))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, ttl, "test-split-3-frames").use { cached =>
          val client = RemoteClient(cached)
          for
            f1 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).start
            _  <- bodySent.get
            f2 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 2))).start
            _  <- IO.sleep(20.millis)
            _  <- release.complete(())
            r1 <- f1.joinWithNever.timeout(2.seconds)
            r2 <- f2.joinWithNever.timeout(2.seconds)
            c  <- calls.get
          yield
            assertEquals(c, 1)
            assertEquals(
              r1,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(1), Json.fromString("split3"))))
            )
            assertEquals(
              r2,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(2), Json.fromString("split3"))))
            )
        }
      yield ()
    }
  }

  test("single request standalone ErrorBodyEnd delivers error with each caller's ID, not cached") {
    import cats.effect.Deferred
    import cats.effect.Ref

    memoryStore().use { cache =>
      for
        calls   <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            val r = req.body.values.head
            Stream.eval(calls.updateAndGet(_ + 1)).flatMap { n =>
              if n == 1 then
                Stream.exec(started.complete(()).void *> release.get) ++
                  Stream.emit(ResponseFrame.lobsterErrorResponse(r.id, JrpcError(-32002, "standalone-err", None)))
              else
                val ok = jsonResp(r.id, "fallback-ok".asJson).noSpaces.getBytes("UTF-8")
                Stream.emit(Fixtures.bodyEnd(ok, r.id))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, ttl, "test-standalone-error").use { cached =>
          val client = RemoteClient(cached)
          for
            f1 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).start
            _  <- started.get
            f2 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 2))).start
            _  <- IO.sleep(20.millis)
            _  <- release.complete(())
            r1 <- f1.joinWithNever.timeout(2.seconds)
            r2 <- f2.joinWithNever.timeout(2.seconds)
            c1 <- calls.get
            r3 <- client.process(httpRequestOf(mkJrpcRequest("getSlot", id = 3)))
            c2 <- calls.get
          yield
            assertEquals(c1, 1)
            assertEquals(c2, 2)
            assertEquals(r1.body.head.hcursor.downField("error").get[Int]("code"), Right(-32002))
            assertEquals(r1.body.head.hcursor.get[Int]("id"), Right(1))
            assertEquals(r2.body.head.hcursor.downField("error").get[Int]("code"), Right(-32002))
            assertEquals(r2.body.head.hcursor.get[Int]("id"), Right(2))
            assertEquals(
              r3,
              CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(3), Json.fromString("fallback-ok"))))
            )
        }
      yield ()
    }
  }

  test("single request upstream exception before TTFB propagates identically to all concurrent callers") {
    import cats.effect.Deferred
    import cats.effect.Ref

    val boom = new IllegalStateException("pre-ttfb-boom")

    memoryStore().use { cache =>
      for
        calls   <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            val r = req.body.values.head
            Stream.eval(calls.updateAndGet(_ + 1)).flatMap { n =>
              if n == 1 then Stream.exec(started.complete(()).void *> release.get) ++ Stream.raiseError[IO](boom)
              else Stream.emit(Fixtures.bodyEnd(jsonResp(r.id, "recovered".asJson).noSpaces.getBytes("UTF-8"), r.id))
            }
          override def healthCheck: Check = Check.always

        _ <- Cached.resource(inner, cache, ttl, "test-pre-ttfb-ex-follower").use { cached =>
          for
            f1    <- cached(httpRequestOf(mkJrpcRequest("getSlot", id = 1))).compile.toList.attempt.start
            _     <- started.get
            f2    <- cached(httpRequestOf(mkJrpcRequest("getSlot", id = 2))).compile.toList.attempt.start
            _     <- IO.sleep(20.millis)
            _     <- release.complete(())
            r1    <- f1.joinWithNever.timeout(2.seconds)
            r2    <- f2.joinWithNever.timeout(2.seconds)
            count <- calls.get
          yield
            assertEquals(count, 1)
            assertEquals(r1, Left(boom))
            assertEquals(r2, Left(boom))
        }
      yield ()
    }
  }

  test("batch upstream stream terminating mid-object without BodyEnd raises IOException") {
    memoryStore().use { cache =>
      val inner = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          val r1     = req.body.values.head
          val prefix = s"""{"jsonrpc":"2.0","id":${r1.id.show},"result":"""".getBytes("UTF-8")
          val hCtx   = Fixtures.idContextOf(prefix, r1.id)
          Stream(
            ResponseFrame.Header(fs2.Chunk.array(prefix), hCtx),
            ResponseFrame.Body(fs2.Chunk.array("truncated".getBytes("UTF-8")), IDContext.Pending)
          )
        override def healthCheck: Check = Check.always

      Cached.resource(inner, cache, ttl, "test-batch-truncated-upstream").use { cached =>
        val batch = RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("mA", id = 1), mkJrpcRequest("mB", id = 2)))
        cached(httpRequestOf(batch)).compile.toList.attempt.timeout(2.seconds).map {
          case Left(_: java.io.IOException)                                                         => ()
          case Left(cf: fs2.CompositeFailure) if cf.all.forall(_.isInstanceOf[java.io.IOException]) => ()
          case other => fail(s"expected IOException on truncated batch upstream, got $other")
        }
      }
    }
  }

  test("single request oversized Body (> maxBytes) with 0 followers delivers intact and skips cache") {
    import cats.effect.Ref

    val smallDesc  = StoreStrategyDesc.Memory(maxBytes = 80L)
    val bigPayload = "b" * 120

    memoryStore(smallDesc).use { cache =>
      for
        calls <- Ref.of[IO, Int](0)
        inner = new Remote:
          override def apply(req: RPCRequest): ResponseStream = TestStream:
            val r    = req.body.values.head
            val h    = s"""{"jsonrpc":"2.0","id":${r.id.show},"result":"""".getBytes("UTF-8")
            val b    = bigPayload.getBytes("UTF-8")
            val e    = """"}""".getBytes("UTF-8")
            val hCtx = Fixtures.idContextOf(h, r.id)
            val eCtx = Fixtures.idContextOf(h ++ b ++ e, r.id)
            Stream.eval(calls.update(_ + 1)).flatMap { _ =>
              Stream(
                ResponseFrame.Header(fs2.Chunk.array(h), hCtx),
                ResponseFrame.Body(fs2.Chunk.array(b), IDContext.Pending),
                ResponseFrame.BodyEnd(fs2.Chunk.array(e), eCtx)
              )
            }
          override def healthCheck: Check = Check.always

        _ <- Cached
          .resource(inner, cache, ttl, "test-single-oversized-body-solo", bufferLimit = limit(smallDesc.maxBytes))
          .use { cached =>
            val client = RemoteClient(cached)
            for
              r1  <- client.process(httpRequestOf(mkJrpcRequest("bigBody", id = 1)))
              r2  <- client.process(httpRequestOf(mkJrpcRequest("bigBody", id = 2)))
              cnt <- calls.get
            yield
              assertEquals(cnt, 2)
              assertEquals(
                r1,
                CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(1), Json.fromString(bigPayload))))
              )
              assertEquals(
                r2,
                CompletedResponse(Status.Ok, HashSet(jsonResp(RequestID.Num(2), Json.fromString(bigPayload))))
              )
          }
      yield ()
    }
  }

  test("WS transport: multi-frame Header+Body+BodyEnd respects exact maxBytes boundaries and caches hits") {
    val hdrBytes = """{"jsonrpc":"2.0","id":1,"result":""".getBytes("UTF-8")
    val bdyBytes = """"0x1234"""".getBytes("UTF-8")
    val endBytes = """}""".getBytes("UTF-8")
    val full     = hdrBytes ++ bdyBytes ++ endBytes
    val fullCtx  = Fixtures.idContextOf(full, RequestID.Num(1))
    val frames   = List(
      ResponseFrame.Header(fs2.Chunk.array(hdrBytes), Fixtures.idContextOf(hdrBytes, RequestID.Num(1))),
      ResponseFrame.Body(fs2.Chunk.array(bdyBytes), IDContext.Pending),
      ResponseFrame.BodyEnd(fs2.Chunk.array(endBytes), fullCtx, None)
    )

    def runWithMaxBytes(wsTransport: Transport, maxBytes: Long): IO[Int] =
      val wsReq = RPCRequest(
        body = WireBody.Built(RequestBody.single(Fixtures.mkJrpcRequest("eth_blockNumber", 1))),
        transport = wsTransport
      )
      val seenShape = new java.util.concurrent.atomic.AtomicReference[Shape]()
      val calls     = AtomicInteger(0)
      val inner     = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream.eval(IO.delay {
            seenShape.set(req.body.shape)
            calls.incrementAndGet()
          }) >> Stream.emits(frames)
        override def healthCheck: Check = Check.always
      val cache = Store(Memory.make(cacheDesc))
      Cached.resource(inner, cache, ttl = 10.seconds, name = "ws-maxbytes", bufferLimit = limit(maxBytes)).use {
        cached =>
          cached(wsReq).compile.drain *> cached(wsReq).compile.drain *> IO.delay {
            assertEquals(seenShape.get(), Shape.Single)
            calls.get()
          }
      }

    WsSession.make().use { session =>
      for
        written <- IO.deferred[Unit]
        ws = Transport.Ws(session, written)
        exactCalls    <- runWithMaxBytes(ws, full.length.toLong)
        overEndCalls  <- runWithMaxBytes(ws, full.length.toLong - 1L)
        overBodyCalls <- runWithMaxBytes(ws, (hdrBytes.length + bdyBytes.length).toLong - 1L)
        overHdrCalls  <- runWithMaxBytes(ws, hdrBytes.length.toLong - 1L)
      yield
        assertEquals(exactCalls, 1)    // exact == maxBytes stored -> 2nd call hits cache
        assertEquals(overEndCalls, 2)  // exceeds at BodyEnd -> not stored
        assertEquals(overBodyCalls, 2) // exceeds at Body -> not stored
        assertEquals(overHdrCalls, 2)  // exceeds at Header -> not stored
    }
  }

  test("WS transport: batch with multiple misses sends multiple RequestBody and caches each item") {
    val calls   = AtomicInteger(0)
    val seenLen = AtomicInteger(0)
    val inner   = new Remote:
      override def apply(req: RPCRequest): ResponseStream = TestStream:
        Stream.eval(IO.delay {
          calls.incrementAndGet()
          seenLen.set(req.body.values.size)
        }) >> Stream.emits(req.body.toList.map { r =>
          val idNum = r.id match
            case RequestID.Num(n) => n
            case RequestID.Txt(_) => 0
          val bytes = s"""{"jsonrpc":"2.0","id":$idNum,"result":"ok-$idNum"}""".getBytes("UTF-8")
          Fixtures.bodyEnd(bytes, r.id)
        })
      override def healthCheck: Check = Check.always

    val cache = Store(Memory.make(StoreStrategyDesc.Memory(maxBytes = 1024 * 1024)))
    (WsSession.make(), Cached.resource(inner, cache, ttl = 10.seconds, name = "ws-batch")).tupled.use {
      (session, cached) =>
        for
          written <- IO.deferred[Unit]
          wsBatch = RPCRequest(
            body = WireBody.Built(
              RequestBody.multiple(
                NonEmptyList.of(
                  Fixtures.mkJrpcRequest("eth_blockNumber", 1),
                  Fixtures.mkJrpcRequest("eth_chainId", 2)
                )
              )
            ),
            transport = Transport.Ws(session, written)
          )
          _ <- cached(wsBatch).compile.drain
          _ <- cached(wsBatch).compile.drain
        yield
          assertEquals(seenLen.get(), 2)
          assertEquals(calls.get(), 1)
    }
  }

  test("ttl = 0s disables Caffeine storage on both HTTP and WS (sequential calls always hit upstream)") {
    val httpCalls = AtomicInteger(0)
    val wsCalls   = AtomicInteger(0)
    val mkInner   = (c: AtomicInteger) =>
      new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream.eval(IO.delay(c.incrementAndGet())) >> Stream.emits(req.body.toList.map { r =>
            val bytes = """{"jsonrpc":"2.0","id":1,"result":"0x1"}""".getBytes("UTF-8")
            Fixtures.bodyEnd(bytes, r.id)
          })
        override def healthCheck: Check = Check.always

    val httpReq = RPCRequest(WireBody.Built(RequestBody.single(Fixtures.mkJrpcRequest("eth_blockNumber", 1))))
    val ticker  = FakeTicker()

    (
      WsSession.make(),
      memoryStore(StoreStrategyDesc.Memory(maxBytes = 1024 * 1024), ticker)
    ).tupled.use { (session, cache) =>
      for
        written <- IO.deferred[Unit]
        wsReq = httpReq.copy(transport = Transport.Ws(session, written))
        _ <- Cached.resource(mkInner(httpCalls), cache, ttl = 0.seconds, name = "zero-ttl-http").use { c =>
          c(httpReq).compile.drain *> c(httpReq).compile.drain
        }
        _ <- Cached.resource(mkInner(wsCalls), cache, ttl = 0.seconds, name = "zero-ttl-ws").use { c =>
          c(wsReq).compile.drain *> c(wsReq).compile.drain
        }
      yield
        assertEquals(httpCalls.get(), 2)
        assertEquals(wsCalls.get(), 2)
    }
  }

  test("HTTP batch with duplicate IDs and a cached item only forwards misses to upstream") {
    val upstreamSizes = scala.collection.mutable.ListBuffer.empty[Int]
    val inner         = new Remote:
      override def apply(req: RPCRequest): ResponseStream = TestStream:
        Stream.eval(IO.delay(upstreamSizes += req.body.values.size)) >> Stream.emits(req.body.toList.map { r =>
          val idNum = r.id match
            case RequestID.Num(n) => n
            case RequestID.Txt(_) => 0
          val bytes = s"""{"jsonrpc":"2.0","id":$idNum,"result":"ok-${r.method.value}"}""".getBytes("UTF-8")
          Fixtures.bodyEnd(bytes, r.id)
        })
      override def healthCheck: Check = Check.always

    val warmReq  = RPCRequest(WireBody.Built(RequestBody.single(Fixtures.mkJrpcRequest("eth_blockNumber", 1))))
    val dupBatch = RPCRequest(
      WireBody.Built(
        RequestBody.multiple(
          NonEmptyList.of(
            Fixtures.mkJrpcRequest("eth_blockNumber", 1), // cached hit
            Fixtures.mkJrpcRequest("eth_chainId", 2),     // miss with dup id 2
            Fixtures.mkJrpcRequest("eth_gasPrice", 2)     // miss with dup id 2
          )
        )
      )
    )
    val cache = Store(Memory.make(StoreStrategyDesc.Memory(maxBytes = 1024 * 1024)))
    Cached.resource(inner, cache, ttl = 10.seconds, name = "dup-partial").use { cached =>
      for
        _ <- cached(warmReq).compile.drain
        _ <- cached(dupBatch).compile.drain
      yield assertEquals(upstreamSizes.toList, List(1, 2))
    }
  }

  test("HTTP partial batch with 1 remaining miss sends Shape.Single and concurrent WS misses bypass singleflight") {
    val httpShapes = scala.collection.mutable.ListBuffer.empty[Shape]
    val httpInner  = new Remote:
      override def apply(req: RPCRequest): ResponseStream = TestStream:
        Stream.eval(IO.delay(httpShapes += req.body.shape)) >> Stream.emits(req.body.toList.map { r =>
          val idNum = r.id match
            case RequestID.Num(n) => n
            case RequestID.Txt(_) => 0
          val bytes = s"""{"jsonrpc":"2.0","id":$idNum,"result":"ok-${r.method.value}"}""".getBytes("UTF-8")
          Fixtures.bodyEnd(bytes, r.id)
        })
      override def healthCheck: Check = Check.always

    val warmReq      = RPCRequest(WireBody.Built(RequestBody.single(Fixtures.mkJrpcRequest("eth_blockNumber", 1))))
    val partialBatch = RPCRequest(
      WireBody.Built(
        RequestBody.multiple(
          NonEmptyList.of(
            Fixtures.mkJrpcRequest("eth_blockNumber", 1), // cached hit
            Fixtures.mkJrpcRequest("eth_chainId", 2)      // single remaining miss -> Shape.Single
          )
        )
      )
    )

    val wsCalls = AtomicInteger(0)
    val cache   = Store(Memory.make(StoreStrategyDesc.Memory(maxBytes = 1024 * 1024)))
    for
      _ <- Cached.resource(httpInner, cache, ttl = 10.seconds, name = "partial-single").use { cached =>
        cached(warmReq).compile.drain *> cached(partialBatch).compile.drain
      }
      _     <- IO(assertEquals(httpShapes.toList, List(Shape.Single, Shape.Single)))
      gate1 <- IO.deferred[Unit]
      gate2 <- IO.deferred[Unit]
      rel   <- IO.deferred[Unit]
      wsInner = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream.eval(IO.delay(wsCalls.incrementAndGet())).flatMap { n =>
            val signal = if n == 1 then gate1.complete(()).void else gate2.complete(()).void
            Stream.exec(signal *> rel.get) ++ Stream.emits(req.body.toList.map { r =>
              val bytes = """{"jsonrpc":"2.0","id":1,"result":"0x1"}""".getBytes("UTF-8")
              Fixtures.bodyEnd(bytes, r.id)
            })
          }
        override def healthCheck: Check = Check.always
      _ <- (WsSession.make(), Cached.resource(wsInner, cache, ttl = 0.seconds, name = "ws-no-coalesce")).tupled.use {
        (session, cached) =>
          for
            written <- IO.deferred[Unit]
            wsReq = warmReq.copy(transport = Transport.Ws(session, written))
            f1 <- cached(wsReq).compile.drain.start
            f2 <- cached(wsReq).compile.drain.start
            _  <- (gate1.get, gate2.get).parTupled.timeout(2.seconds)
            _  <- rel.complete(())
            _  <- (f1.joinWithNever, f2.joinWithNever).parTupled.timeout(2.seconds)
          yield ()
      }
    yield assertEquals(wsCalls.get(), 2)
  }

  test("synchronous exception constructing inner(req) propagates original error to callers instead of abort") {
    val boom  = new IllegalStateException("inner construction failed")
    val inner = new Remote:
      override def apply(req: RPCRequest): ResponseStream = throw boom
      override def healthCheck: Check                     = Check.always

    val req   = RPCRequest(WireBody.Built(RequestBody.single(Fixtures.mkJrpcRequest("eth_blockNumber", 1))))
    val cache = Store(Memory.make(StoreStrategyDesc.Memory(maxBytes = 1024 * 1024)))
    Cached.resource(inner, cache, ttl = 10.seconds, name = "inner-throw").use { cached =>
      cached(req).compile.drain.attempt.map(res => assertEquals(res, Left(boom)))
    }
  }

  test("lookup discards a truncated prefix before the next header, across chunk boundaries") {
    val id     = RequestID.Num(1)
    val bytes  = """{"jsonrpc":"2.0","id":1,"result":42}""".getBytes("UTF-8")
    val prefix = ResponseFrame.Header(Chunk.array("{broken".getBytes("UTF-8")), IDContext.Pending)
    val ctx    = Fixtures.idContextOf(bytes, id)
    val good   = ResponseFrame.withId(bytes, (ctx.from, ctx.to), id)
    List(Stream.chunk(Chunk.singleton(prefix) ++ good), Stream.emit(prefix) ++ Stream.chunk(good)).traverse_ { frames =>
      val store = new Remote:
        def apply(req: RPCRequest): ResponseStream = TestStream(frames)
        def healthCheck: Check                     = Check.always
      val calls = AtomicInteger(0)
      Cached.resource(CountingMock(calls, 0), store, ttl, "lookup").use { cached =>
        cached(httpRequestOf(mkJrpcRequest("eth_blockNumber", 1))).compile.toList.map { result =>
          assertEquals(result, good.toList)
          assertEquals(calls.get(), 0)
        }
      }
    }
  }

  test("writeThrough intercept resets accumulator on new Header after a truncated prior Header") {
    val r1         = Fixtures.mkJrpcRequest("eth_chainId", 1)
    val r2         = Fixtures.mkJrpcRequest("eth_blockNumber", 2)
    val validBytes = """{"jsonrpc":"2.0","id":2,"result":"0x42"}""".getBytes("UTF-8")
    val header1    =
      ResponseFrame.Header(Chunk.array("""{"jsonrpc":"2.0","id":1,"result":"""".getBytes("UTF-8")), IDContext.Pending)
    val header2 = ResponseFrame.Header(Chunk.array(validBytes.take(16)), IDContext.Pending)
    val end2    = ResponseFrame.BodyEnd(
      Chunk.array(validBytes.drop(16)),
      Fixtures.idContextOf(validBytes, RequestID.Num(2)),
      None
    )

    val calls = new AtomicInteger(0)
    val inner = new Remote:
      override def apply(req: RPCRequest): ResponseStream = TestStream:
        Stream.eval(IO.delay(calls.incrementAndGet())).flatMap { _ =>
          Stream.emits(List(header1, header2, end2))
        }
      override def healthCheck: Check = Check.always

    // Duplicate ID on r1 routes the batch through writeThrough (intercept); r1 is truncated (no BodyEnd), r2 completes normally.
    val batchReq = httpRequestOf(RequestBody.multiple(NonEmptyList.of(r1, r1, r2)))
    val r2Req    = httpRequestOf(Fixtures.mkJrpcRequest("eth_blockNumber", 99))
    val cache    = Store(Memory.make(StoreStrategyDesc.Memory(maxBytes = 1024 * 1024)))
    Cached.resource(inner, cache, ttl = 10.seconds, name = "header-reset").use { cached =>
      for
        _      <- cached(batchReq).compile.drain
        frames <- cached(r2Req).compile.toList
      yield
        assertEquals(calls.get(), 1)
        val payload = new String(
          frames.flatMap {
            case ResponseFrame.Header(c, _)     => c.toList
            case ResponseFrame.Body(c, _)       => c.toList
            case ResponseFrame.BodyEnd(c, _, _) => c.toList
            case _                              => Nil
          }.toArray,
          "UTF-8"
        )
        assertEquals(payload, """{"jsonrpc":"2.0","id":99,"result":"0x42"}""")
    }
  }

  test("writeThrough intercept isolates store write failures from the client stream") {
    val failingCache = new StoreStrategy:
      val healthCheck                                             = Check.always
      def getAll(keys: List[Store.Key])                           = IO.pure(Map.empty)
      def put(key: Store.Key, response: StoredResponse): IO[Unit] =
        IO.raiseError(new RuntimeException("cache write failed"))

    val counter = new AtomicInteger(0)
    val inner   = CountingMock(counter, "0x1")
    val r1      = Fixtures.mkJrpcRequest("eth_blockNumber", 1)
    val r2      = Fixtures.mkJrpcRequest("eth_chainId", 2)
    val req     = httpRequestOf(RequestBody.multiple(NonEmptyList.of(r1, r1, r2)))

    Cached.resource(inner, Store(failingCache), ttl = 10.seconds, name = "failing-put").use { cached =>
      cached(req).compile.toList.map { frames =>
        assertEquals(frames.count(_.isInstanceOf[ResponseFrame.BodyEnd]), 3)
      }
    }
  }
}

object CachedTest:

  def httpRequestOf(req: WireRequest): RPCRequest =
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
    override def apply(req: RPCRequest): ResponseStream = TestStream:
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
    override def apply(req: RPCRequest): ResponseStream = TestStream:
      val frames = req.body.toList.map { r =>
        counter.incrementAndGet()
        val bytes = jsonResp(r.id, Json.fromString(r.method.value)).noSpaces.getBytes("UTF-8")
        Fixtures.bodyEnd(bytes, r.id)
      }
      Stream.emits(frames)
    override def healthCheck: Check = Check.always

  case class ErrorMock(counter: AtomicInteger) extends Remote:
    override def apply(req: RPCRequest): ResponseStream = TestStream:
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
    override def apply(req: RPCRequest): ResponseStream = TestStream:
      Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
        val frames = req.body.toList.flatMap { r =>
          val full  = jsonResp(r.id, result.asJson).noSpaces.getBytes("UTF-8")
          val third = full.length / 3
          val ctx   = Fixtures.idContextOf(full, r.id)
          List(
            ResponseFrame.Header(fs2.Chunk.array(full.take(third)), IDContext.Pending),
            ResponseFrame.Body(fs2.Chunk.array(full.slice(third, third * 2)), IDContext.Pending),
            ResponseFrame.BodyEnd(fs2.Chunk.array(full.drop(third * 2)), ctx)
          )
        }
        Stream.emits(frames)
      }
    override def healthCheck: Check = Check.always

  /**
   * Mock that puts all bytes (including the id field) in the Header chunk; BodyEnd chunk is empty.
   */
  case class HeaderOnlyIdMock(counter: AtomicInteger, result: Int) extends Remote:
    override def apply(req: RPCRequest): ResponseStream = TestStream:
      Stream.eval(IO.delay(counter.incrementAndGet())).flatMap { _ =>
        val frames = req.body.toList.flatMap { r =>
          val full = jsonResp(r.id, result.asJson).noSpaces.getBytes("UTF-8")
          val ctx  = Fixtures.idContextOf(full, r.id)
          List(
            ResponseFrame.Header(fs2.Chunk.array(full), IDContext.Pending),
            ResponseFrame.BodyEnd(fs2.Chunk.empty, ctx)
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
    override def apply(req: RPCRequest): ResponseStream = TestStream:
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
            ResponseFrame.Header(fs2.Chunk.array(headerBytes), IDContext.Pending),
            ResponseFrame.BodyEnd(fs2.Chunk.array(bodyEndBytes), ctx)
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
    override def apply(req: RPCRequest): ResponseStream = TestStream:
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
    override def apply(req: RPCRequest): ResponseStream = TestStream:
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
    override def apply(req: RPCRequest): ResponseStream = TestStream:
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
    override def apply(req: RPCRequest): ResponseStream = TestStream:
      Stream
        .emits(req.body.toList)
        .map(r => ResponseFrame.lobsterErrorResponse(r.id, JrpcErrors.internalError("not found")))
    override def healthCheck: Check = Check.always

  final class FakeTicker extends Ticker:
    private val nanos                    = AtomicLong(0L)
    override def read(): Long            = nanos.get()
    def advance(d: FiniteDuration): Unit = { val _ = nanos.addAndGet(d.toNanos) }
