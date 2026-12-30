// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package cache

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import lobster.desc.StoreStrategyDesc
import lobster.remotes.*
import lobster.remotes.CachedTest.CountingPerRequestMock
import munit.CatsEffectSuite
import scala.concurrent.duration.*

/**
 * A `Cache` whose store is a remote like any other, with and without blocks in front of it.
 */
class StoreCompositionTest extends CatsEffectSuite {

  private final class FakeStore(
      rows: Ref[IO, Map[Store.Key, Store.Entry]],
      val reads: Ref[IO, Int],
      val failing: Ref[IO, Boolean],
      override val healthCheck: Check
  ) extends Remote:
    def methods: IO[Set[String]] = rows.get.map(_.keySet.map(_.method))

    private val delegate = Store(new StoreStrategy:
      val healthCheck                                                    = FakeStore.this.healthCheck
      def getAll(keys: List[Store.Key]): IO[Map[Store.Key, Store.Entry]] =
        failing.get.ifM(
          IO.raiseError(RuntimeException("down")),
          reads.update(_ + 1) *> IO.sleep(20.millis) *> rows.get.map(_.filter(kv => keys.contains(kv._1)))
        )
      def put(key: Store.Key, response: StoredResponse): IO[Unit] =
        failing.get.ifM(IO.raiseError(RuntimeException("down")), rows.update(_.updated(key, response.entry))))

    def apply(req: RPCRequest): ResponseStream = delegate(req)

  private def fakeStore(health: Check = Check.always): IO[FakeStore] =
    (IO.ref(Map.empty[Store.Key, Store.Entry]), IO.ref(0), IO.ref(false)).mapN(FakeStore(_, _, _, health))

  private def cached(store: Remote, node: Remote, name: String = "cache"): Resource[IO, RemoteClient] =
    Cached.resource(node, store, 1.minute, name).map(RemoteClient(_))

  private def batch(calls: (Int, String)*): RPCRequest =
    val wires = calls.toList.map((id, method) => Fixtures.mkJrpcRequest(method, id))
    RPCRequest(WireBody.Built(RequestBody.multiple(NonEmptyList.fromListUnsafe(wires))))

  private def answers(calls: (Int, String)*): Set[io.circe.Json] =
    calls.map((id, method) => CompletedResponse.simpleMockWithID(RequestID.Num(id), method).body.head).toSet

  private def eventually[A](io: IO[A])(ok: A => Boolean): IO[A] =
    io.flatMap(a => if ok(a) then IO.pure(a) else IO.sleep(5.millis) *> eventually(io)(ok)).timeout(5.seconds)

  test("Backpressure can reject a store write without changing the upstream answer") {
    val asked     = AtomicInteger(0)
    val exhausted = RateLimitInfo(limit = 1, remaining = 0, resetAt = Instant.EPOCH, retryAfter = 1.second)
    for
      store <- fakeStore()
      costs <- IO.ref(List.empty[Long])
      strategy = new BackpressureStrategy:
        def acquire(cost: Long): IO[Admission] = costs.modify { previous =>
          val result = if previous.isEmpty then Admission.Admitted else Admission.Rejected(exhausted)
          (cost :: previous, result)
        }
      answer <- cached(Backpressure(store, strategy), CountingPerRequestMock(asked)).use { client =>
        client.process(batch(1 -> "a")).flatTap(_ => eventually(costs.get)(_.size == 2))
      }
      reads <- store.reads.get
      kept  <- store.methods
    yield
      assertEquals(answer.body.toSet, answers(1 -> "a"))
      assertEquals(asked.get(), 1)
      assertEquals(reads, 1)
      assertEquals(kept, Set.empty[String])
  }

  test("Memory skips expired writes and entries whose metadata exceeds the store budget") {
    val bytes = """{"id":1,"result":1}""".getBytes("UTF-8")
    val entry = Store.Entry(bytes, (1, 7))
    val key   = Store.Key("a", None)
    Memory.resource(StoreStrategyDesc.Memory(bytes.length.toLong)).use { memory =>
      for
        _ <- memory.put(key, StoredResponse(entry, 1.minute.fromNow))
        _ <- memory.put(key, StoredResponse(entry.copy(metadata = Some(Chunk.singleton(1.toByte))), 1.minute.fromNow))
        _ <- memory.put(key, StoredResponse(entry.copy(bytes = bytes.clone()), (-1).second.fromNow))
        found <- memory.getAll(List(key))
      yield assertEquals(found.get(key), Some(entry))
    }
  }

  test("Cache rejects a positive TTL that would produce ttlMs = 0") {
    Cached.resource(Deny, Deny, 500.micros, "invalid").use(_ => IO.unit).attempt.map { result =>
      assert(result.left.exists(_.isInstanceOf[IllegalArgumentException]))
    }
  }

  test("absent and null params share a key but an empty argument list stays distinct") {
    val call                      = Fixtures.mkJrpcRequest("a")
    def key(params: Option[Json]) = RPCRequest.Key.from(call.copy(params = params), Map.empty)
    assertEquals(key(Some(Json.Null)), key(None))
    assertNotEquals(key(Some(Json.arr())), key(None))
  }

  test("a null result written through Cache cannot suppress failover") {
    val end  = Fixtures.bodyEnd("""{"id":1,"result":null}""".getBytes("UTF-8"), RequestID.Num(1))
    val node = new Remote:
      override val healthCheck: Check            = Check.always
      def apply(req: RPCRequest): ResponseStream = TestStream(Stream.emit(end))
    val store    = Store(Memory.make(StoreStrategyDesc.Memory(1024)))
    val fallback = CountingPerRequestMock(AtomicInteger(0))
    cached(store, node).use { writer =>
      for
        _      <- writer.process(batch(1 -> "a"))
        answer <- RemoteClient(Failover(store, fallback)).process(batch(2 -> "a"))
      yield assertEquals(answer.body.toSet, answers(2 -> "a"))
    }
  }

  test("Cache and a direct store.put through a Switch store the same result and metadata") {
    val bytes = """{"jsonrpc":"2.0", "result": {"value": 42}, "id":1, "extra":true}""".getBytes("UTF-8")
    val meta  = Chunk.array(""", "__metadata": {"origin":"node"}""".getBytes("UTF-8"))
    val node  = new Remote:
      override val healthCheck: Check            = Check.always
      def apply(req: RPCRequest): ResponseStream =
        TestStream(Stream.emit(Fixtures.bodyEnd(bytes, RequestID.Num(1)).copy(metadata = Some(meta))))
    def routed    = route("a", Store(Memory.make(StoreStrategyDesc.Memory(1024))), Deny)
    val fromCache = routed
    val direct    = routed
    val params    = Json.obj(
      "method"   -> Json.fromString("a"),
      "ttlMs"    -> Json.fromInt(60000),
      "result"   -> Json.obj("value" -> Json.fromInt(42)),
      "metadata" -> Json.obj("origin" -> Json.fromString("node"))
    )
    val put = CachedTest.httpRequestOf(Fixtures.mkJrpcRequest("store.put", 2, Some(params)))
    def replay(store: Remote): IO[String] =
      store(CachedTest.httpRequestOf(Fixtures.mkJrpcRequest("a", 42)))
        .encode(Shape.Single)
        .compile
        .toList
        .map(chunks => new String(Chunk.concat(chunks).toArray, "UTF-8"))
    cached(fromCache, node).use { client =>
      for
        _           <- client.process(batch(1 -> "a"))
        _           <- direct(put).drain
        cachedReply <- replay(fromCache)
        directReply <- replay(direct)
      yield
        assertEquals(cachedReply, directReply)
        val expected = Json.obj(
          "jsonrpc"    -> Json.fromString("2.0"),
          "id"         -> Json.fromInt(42),
          "result"     -> Json.obj("value" -> Json.fromInt(42)),
          "__metadata" -> Json.obj("origin" -> Json.fromString("node"))
        )
        assertEquals(io.circe.parser.parse(cachedReply), Right(expected))
    }
  }

  test("a hit preserves the frames of the store without copying the payload") {
    val request = batch(42 -> "a")
    val end     = Fixtures.bodyEnd("""{"id":42,"result":1}""".getBytes("UTF-8"), RequestID.Num(42))
    val store   = new Remote:
      override val healthCheck: Check            = Check.always
      def apply(req: RPCRequest): ResponseStream = TestStream(Stream.emit(end))
    Cached.resource(Deny, store, 1.minute, "cached").use { cache =>
      cache(request).compile.toList.map(frames => assert(frames.size == 1 && (frames.head eq end)))
    }
  }

  test("a batch takes what the store has, asks the node for the rest, and the store keeps it") {
    val asked = AtomicInteger(0)
    for
      store <- fakeStore()
      _     <- cached(store, CountingPerRequestMock(asked)).use { client =>
        for
          _      <- client.process(batch(1 -> "a"))
          _      <- eventually(store.methods)(_ == Set("a"))
          answer <- client.process(batch(7 -> "a", 8 -> "b", 9 -> "c"))
          _      <- eventually(store.methods)(_ == Set("a", "b", "c"))
        yield
          assertEquals(answer.body.toSet, answers(7 -> "a", 8 -> "b", 9 -> "c"))
          assertEquals(asked.get(), 3)
      }
    yield ()
  }

  test("identical requests at the same time read the store once") {
    val asked = AtomicInteger(0)
    // The time only advances when all the requests wait, so none of them comes after the read.
    TestControl.executeEmbed(for
      store <- fakeStore()
      _     <- cached(store, CountingPerRequestMock(asked)).use { client =>
        for
          _       <- client.process(batch(1 -> "a"))
          _       <- eventually(store.methods)(_ == Set("a"))
          before  <- store.reads.get
          answers <- List.range(0, 50).parTraverse(id => client.process(batch(id -> "a")))
          after   <- store.reads.get
        yield
          assertEquals(before, 1)
          assertEquals(after - before, 1)
          assertEquals(answers.size, 50)
          assertEquals(asked.get(), 1)
      }
    yield ())
  }

  test("calls of a batch with the same id get their own answers") {
    for
      store <- fakeStore()
      _     <- cached(store, CountingPerRequestMock(AtomicInteger(0))).use { client =>
        for
          _      <- client.process(batch(1 -> "a", 2 -> "b"))
          _      <- eventually(store.methods)(_ == Set("a", "b"))
          answer <- client.process(batch(5 -> "a", 5 -> "b"))
        yield assertEquals(answer.body.toSet, answers(5 -> "a", 5 -> "b"))
      }
    yield ()
  }

  test("a partial hit with duplicate ids reads the store only once") {
    val asked = AtomicInteger(0)
    for
      store <- fakeStore()
      _     <- cached(store, CountingPerRequestMock(asked)).use { client =>
        for
          _      <- client.process(batch(1 -> "a"))
          _      <- eventually(store.methods)(_ == Set("a"))
          before <- store.reads.get
          answer <- client.process(batch(7 -> "a", 7 -> "b"))
          after  <- store.reads.get
        yield
          assertEquals(answer.body.toSet, answers(7 -> "a", 7 -> "b"))
          assertEquals(asked.get(), 2)
          assertEquals(after - before, 1)
      }
    yield ()
  }

  test("Failover reads the shared Store and sends only misses upstream without storing them") {
    val asked  = AtomicInteger(0)
    val node   = CountingPerRequestMock(asked)
    val store  = Store(Memory.make(StoreStrategyDesc.Memory(1024)))
    val replay = RemoteClient(Failover(store, node))
    cached(store, node).use { writer =>
      for
        _      <- writer.process(batch(1 -> "a"))
        result <- replay.process(batch(2 -> "a", 3 -> "b"))
        after  <- IO.delay(asked.get())
        _      <- replay.process(batch(4 -> "b"))
      yield
        assertEquals(result.body.toSet, answers(2 -> "a", 3 -> "b"))
        assertEquals(after, 2)
        assertEquals(asked.get(), 3)
    }
  }

  test("a store that fails or is unhealthy costs nothing to the client") {
    for
      failing <- fakeStore().flatTap(_.failing.set(true))
      down    <- fakeStore(Check.never)
      _       <- List(failing, down).traverse_ { store =>
        cached(store, CountingPerRequestMock(AtomicInteger(0)))
          .use(_.process(batch(1 -> "a", 2 -> "b")))
          .map(answer => assertEquals(answer.body.toSet, answers(1 -> "a", 2 -> "b")))
      }
      reads <- down.reads.get
    yield assertEquals(reads, 0)
  }

  test("OutlierDetection in front of a store ejects it on failures, not on misses") {
    for
      store <- fakeStore()
      _     <- OutlierDetection.make(store, consecutiveFailures = 3).use { guarded =>
        cached(guarded, CountingPerRequestMock(AtomicInteger(0))).use { client =>
          for
            _       <- List.range(0, 10).traverse_(i => client.process(batch(1 -> s"m$i")))
            healthy <- guarded.healthCheck.get
            _       <- store.failing.set(true)
            _       <- List.range(0, 5).traverse_(i => client.process(batch(1 -> s"n$i")))
            ejected <- eventually(guarded.healthCheck.get)(!_)
          yield
            assert(healthy)
            assert(!ejected)
        }
      }
    yield ()
  }

  test("OutlierDetection counts store.put successes and transport failures like any other method") {
    val params = Json.obj("method" -> Json.fromString("a"), "ttlMs" -> Json.fromInt(60000), "result" -> Json.True)
    val write  = CachedTest.httpRequestOf(WireRequest(RequestID.Num(1), RpcMethod("store.put"), Some(params)))
    fakeStore().flatMap { store =>
      OutlierDetection.make(store, consecutiveFailures = 1).use { guarded =>
        for
          _       <- guarded(write).drain
          healthy <- guarded.healthCheck.get
          _       <- store.failing.set(true)
          _       <- guarded(write).drain
          after   <- guarded.healthCheck.get
        yield
          assert(healthy)
          assert(!after, "a failed write must still eject the store")
      }
    }
  }

  test("on a shared route a successful write resets the consecutive failure count") {
    val params = Json.obj("method" -> Json.fromString("a"), "ttlMs" -> Json.fromInt(60000), "result" -> Json.True)
    val write  = CachedTest.httpRequestOf(WireRequest(RequestID.Num(1), RpcMethod("store.put"), Some(params)))
    fakeStore().flatMap { store =>
      OutlierDetection.make(store, consecutiveFailures = 2).use { guarded =>
        def failure = store.failing.set(true) *> guarded(batch(1 -> "a")).drain
        for
          _       <- failure *> store.failing.set(false) *> guarded(write).drain *> failure
          healthy <- guarded.healthCheck.get
          _       <- failure
          after   <- guarded.healthCheck.get
        yield
          assert(healthy)
          assert(!after)
      }
    }
  }

  test("a Switch can isolate read failures from successful writes for OutlierDetection") {
    for
      store <- fakeStore()
      reads = new Remote:
        def apply(req: RPCRequest): ResponseStream =
          ResponseStream.errors(
            req.body.toList.map(_.id),
            JrpcErrors.internalError("down"),
            ErrorSource.Transport("down")
          )
        override val healthCheck: Check = Check.always
      _ <- OutlierDetection.make(reads, consecutiveFailures = 3).use { guarded =>
        val switch = Switch.method(IndexedSeq(RpcMethod("store.put") -> store), guarded, SwitchHealthMode.AllHealthy)
        cached(switch, CountingPerRequestMock(AtomicInteger(0))).use { client =>
          for
            _ <- List("a", "b")
              .traverse_(m => client.process(batch(1 -> m)) *> eventually(store.methods)(_.contains(m)))
            _       <- client.process(batch(1 -> "c"))
            healthy <- guarded.healthCheck.get
          yield assert(!healthy)
        }
      }
    yield ()
  }

  private def route(method: String, target: Remote, other: Remote): Remote =
    val writes =
      Switch.param("$.method", Map(method -> target), other, SwitchHealthMode.AllHealthy).fold(fail(_), identity)
    Switch.method(
      IndexedSeq(RpcMethod(method) -> target, RpcMethod("store.put") -> writes),
      other,
      SwitchHealthMode.AllHealthy
    )

  test("a Switch routes reads by method and store.put by params.method") {
    val asked = AtomicInteger(0)
    for
      (blocks, others) <- (fakeStore(), fakeStore()).tupled
      switch = route("block", blocks, others)
      _ <- cached(switch, CountingPerRequestMock(asked)).use { client =>
        for
          _      <- client.process(batch(1 -> "block", 2 -> "other"))
          _      <- eventually(blocks.methods.product(others.methods))(_ == (Set("block"), Set("other")))
          answer <- client.process(batch(3 -> "block", 4 -> "other"))
        yield assertEquals(answer.body.toSet, answers(3 -> "block", 4 -> "other"))
      }
    yield assertEquals(asked.get(), 2)
  }

  test("a Switch can send some methods to memory and the others to another store") {
    val asked  = AtomicInteger(0)
    val memory = Memory.make(StoreStrategyDesc.Memory(1024 * 1024))
    for
      store <- fakeStore()
      switch = route("hot", Store(memory), store)
      _ <- cached(switch, CountingPerRequestMock(asked)).use { client =>
        for
          _      <- client.process(batch(1 -> "hot", 2 -> "cold"))
          _      <- eventually(store.methods)(_ == Set("cold"))
          _      <- eventually(memory.getAll(List(Store.Key("hot", None))))(_.nonEmpty)
          answer <- client.process(batch(3 -> "hot", 4 -> "cold"))
        yield assertEquals(answer.body.toSet, answers(3 -> "hot", 4 -> "cold"))
      }
    yield assertEquals(asked.get(), 2)
  }

  test("a MethodFilter can make a store read-only by refusing store.put") {
    for
      store <- fakeStore()
      filter = MethodFilter(store, MethodFilterMode.Deny, List("store[.]put"))
      _ <- cached(filter, CountingPerRequestMock(AtomicInteger(0))).use { client =>
        for
          answer <- client.process(batch(1 -> "a", 2 -> "b"))
          _      <- client.process(batch(3 -> "a"))
          kept   <- store.methods
        yield
          assertEquals(answer.body.toSet, answers(1 -> "a", 2 -> "b"))
          assertEquals(kept, Set.empty[String])
      }
    yield ()
  }

  test("a nested Cache processes requests normally without bypassing its own storage") {
    val asked = AtomicInteger(0)
    for
      store <- fakeStore()
      memory = Store(Memory.make(StoreStrategyDesc.Memory(1024 * 1024)))
      _ <- Cached.resource(store, memory, 1.minute, "memory").use { nested =>
        cached(nested, CountingPerRequestMock(asked)).use { client =>
          for
            _      <- client.process(batch(1 -> "a"))
            _      <- eventually(memory.strategy.getAll(List(Store.Key("a", None))))(_.nonEmpty)
            answer <- client.process(batch(2 -> "a"))
            kept   <- store.methods
            _ = assertEquals(kept, Set.empty[String])
          yield assertEquals(answer.body.toSet, answers(2 -> "a"))
        }
      }
    yield assertEquals(asked.get(), 1)
  }
}
