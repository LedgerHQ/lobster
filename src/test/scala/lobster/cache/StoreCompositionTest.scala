// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package cache

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Resource
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import fs2.Stream
import io.circe.Json
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import lobster.desc.StoreStrategyDesc
import lobster.remotes.*
import lobster.remotes.CachedTest.CountingPerRequestMock
import munit.CatsEffectSuite
import scala.concurrent.duration.*

class StoreCompositionTest extends CatsEffectSuite:
  private def memory   = Memory.make(StoreStrategyDesc.Memory(1024))
  private val rejected = Admission.Rejected(RateLimitInfo(1, 0, Instant.EPOCH, 1.second))

  private def cached(store: StoreStrategy, node: Remote): Resource[IO, RemoteClient] =
    Cached.resource(node, store, 1.minute, "cache").map(RemoteClient(_))

  private def batch(calls: (Int, String)*): RPCRequest =
    val wires = calls.toList.map((id, method) => Fixtures.mkJrpcRequest(method, id))
    RPCRequest(WireBody.Built(RequestBody.multiple(NonEmptyList.fromListUnsafe(wires))))

  private def answers(calls: (Int, String)*): Set[Json] =
    calls.map((id, method) => CompletedResponse.simpleMockWithID(RequestID.Num(id), method).body.head).toSet

  test("a batch spends one token per distinct key and one per write; rejected writes leave the answer intact") {
    val asked = AtomicInteger(0)
    val store = memory
    for
      costs <- IO.ref(List.empty[Long])
      strategy = new BackpressureStrategy:
        def acquire(cost: Long): IO[Admission] = costs.modify { previous =>
          (cost :: previous, if previous.isEmpty then Admission.Admitted else rejected)
        }
      answer <- cached(StoreBackpressure(store, strategy), CountingPerRequestMock(asked)).use { client =>
        client.process(batch(1 -> "a", 2 -> "b", 3 -> "a"))
      }
      charges <- costs.get
      kept    <- store.getAll(List(Store.Key("a", None), Store.Key("b", None)))
    yield
      assertEquals(charges.reverse, List(2L, 1L, 1L))
      assertEquals(answer.body.toSet, answers(1 -> "a", 2 -> "b", 3 -> "a"))
      assertEquals(asked.get(), 2)
      assert(kept.isEmpty)
  }

  test("rejected reads skip storage and go upstream, even on a warm key") {
    val store   = memory
    val limiter = new BackpressureStrategy:
      def acquire(cost: Long): IO[Admission] = IO.pure(rejected)
    val asked = AtomicInteger(0)
    for
      _     <- cached(store, CountingPerRequestMock(asked)).use(_.process(batch(1 -> "a")))
      reply <- cached(StoreBackpressure(store, limiter), CountingPerRequestMock(asked)).use(_.process(batch(2 -> "a")))
    yield
      assertEquals(reply.body.toSet, answers(2 -> "a"))
      assertEquals(asked.get(), 2)
  }

  test("time spent in write admission counts against the original TTL") {
    val store = memory
    for
      attempts <- IO.ref(0)
      limiter = new BackpressureStrategy:
        def acquire(cost: Long): IO[Admission] = attempts.getAndUpdate(_ + 1).flatMap {
          case 0 => IO.pure(Admission.Admitted)
          case _ => IO.sleep(50.millis).as(Admission.Admitted)
        }
      _ <- Cached
        .resource(CountingPerRequestMock(AtomicInteger(0)), StoreBackpressure(store, limiter), 10.millis, "cache")
        .use { cache =>
          cache(batch(1 -> "a")).drain
        }
      count <- attempts.get
      found <- store.getAll(List(Store.Key("a", None)))
    yield
      assertEquals(count, 2)
      assert(found.isEmpty)
  }

  test("Memory skips expired writes and entries whose upstream name exceeds the store budget") {
    val bytes = """{"id":1,"result":1}""".getBytes("UTF-8")
    val entry = Store.Entry(bytes, (1, 7))
    val key   = Store.Key("a", None)
    Memory.resource(StoreStrategyDesc.Memory(bytes.length.toLong)).use { memory =>
      for
        _     <- memory.put(key, StoredResponse(entry, 1.minute.fromNow))
        _     <- memory.put(key, StoredResponse(entry.copy(upstream = Some("node")), 1.minute.fromNow))
        _     <- memory.put(key, StoredResponse(entry.copy(bytes = bytes.clone()), (-1).second.fromNow))
        found <- memory.getAll(List(key))
      yield assertEquals(found.get(key), Some(entry))
    }
  }

  test("Cache rejects a positive TTL below one millisecond") {
    Cached.resource(Deny, memory, 500.micros, "invalid").use(_ => IO.unit).attempt.map { result =>
      assert(result.left.exists(_.isInstanceOf[IllegalArgumentException]))
    }
  }

  test("absent and null params share a key but an empty argument list stays distinct") {
    val call                      = Fixtures.mkJrpcRequest("a")
    def key(params: Option[Json]) = Store.Key.from(call.copy(params = params), Map.empty)
    assertEquals(key(Some(Json.Null)), key(None))
    assertNotEquals(key(Some(Json.arr())), key(None))
  }

  test("Cache skips null results") {
    val bytes = """{"jsonrpc":"2.0","id":1,"result":null}""".getBytes("UTF-8")
    val node  = new Remote:
      override val healthCheck: Check            = Check.always
      def apply(req: RPCRequest): ResponseStream =
        ResponseStream.decode(Stream.chunk(Chunk.array(bytes)), Version.V2, None)
    val store = memory
    cached(store, node).use { writer =>
      writer.process(batch(1 -> "a")) *> store.getAll(List(Store.Key("a", None))).map(found => assert(found.isEmpty))
    }
  }

  test("Cache passes the original response array and upstream name through backpressure to the store") {
    val bytes = """{"jsonrpc":"2.0", "result": {"value": 42}, "id":1}""".getBytes("UTF-8")
    val node  = new Remote:
      override val healthCheck: Check            = Check.always
      def apply(req: RPCRequest): ResponseStream =
        ResponseStream.decode(Stream.chunk(Chunk.array(bytes)), Version.V2, Some("node"))
    val store   = memory
    val limiter = new BackpressureStrategy:
      def acquire(cost: Long): IO[Admission] = IO.pure(Admission.Admitted)
    val key = Store.Key("a", None)
    cached(StoreBackpressure(store, limiter), node).use { client =>
      for
        _      <- client.process(batch(1 -> "a"))
        entry  <- store.getAll(List(key)).map(_(key))
        replay <- client.process(batch(42 -> "a"))
      yield
        assert(entry.bytes eq bytes)
        assertEquals(entry.upstream, Some("node"))
        assertEquals(replay.body.head.hcursor.get[Int]("id"), Right(42))
        assertEquals(replay.body.head.hcursor.downField("result").get[Int]("value"), Right(42))
    }
  }

  test("identical concurrent requests share the read and the write quota") {
    val asked = AtomicInteger(0)
    TestControl.executeEmbed(for
      costs <- IO.ref(List.empty[Long])
      limiter = new BackpressureStrategy:
        def acquire(cost: Long): IO[Admission] = costs.update(cost :: _) *> IO.sleep(20.millis).as(Admission.Admitted)
      _ <- cached(StoreBackpressure(memory, limiter), CountingPerRequestMock(asked)).use { client =>
        List.range(0, 50).parTraverse_(id => client.process(batch(id -> "a")))
      }
      charges <- costs.get
    yield
      assertEquals(charges, List(1L, 1L))
      assertEquals(asked.get(), 1))
  }

  test("a partial hit with duplicate ids reads the store only once and replays each answer") {
    val asked = AtomicInteger(0)
    val base  = memory
    for
      reads <- IO.ref(0)
      store = new StoreStrategy:
        export base.healthCheck
        export base.put
        def getAll(keys: List[Store.Key]) = reads.update(_ + 1) *> base.getAll(keys)
      _ <- cached(store, CountingPerRequestMock(asked)).use { client =>
        for
          _      <- client.process(batch(1 -> "a"))
          answer <- client.process(batch(7 -> "a", 7 -> "b"))
          count  <- reads.get
          warm   <- client.process(batch(5 -> "a", 5 -> "b"))
        yield
          assertEquals(answer.body.toSet, answers(7 -> "a", 7 -> "b"))
          assertEquals(warm.body.toSet, answers(5 -> "a", 5 -> "b"))
          assertEquals(asked.get(), 2)
          assertEquals(count, 2)
      }
    yield ()
  }

  test("an unhealthy store spends no quota and does not affect the upstream answer") {
    val down = new StoreStrategy:
      val healthCheck                                      = Check.never
      def getAll(keys: List[Store.Key])                    = IO.pure(Map.empty[Store.Key, Store.Entry])
      def put(key: Store.Key, response: => StoredResponse) = IO.unit
    for
      costs <- IO.ref(0L)
      limiter = new BackpressureStrategy:
        def acquire(cost: Long): IO[Admission] = costs.update(_ + cost).as(Admission.Admitted)
      answer <- cached(StoreBackpressure(down, limiter), CountingPerRequestMock(AtomicInteger(0)))
        .use(_.process(batch(1 -> "a")))
      spent <- costs.get
    yield
      assertEquals(spent, 0L)
      assertEquals(answer.body.toSet, answers(1 -> "a"))
  }
