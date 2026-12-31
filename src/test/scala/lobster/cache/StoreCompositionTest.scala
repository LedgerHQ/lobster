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
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import java.util.concurrent.atomic.AtomicInteger
import lobster.desc.StoreBackpressureDesc
import lobster.desc.StoreStrategyDesc
import lobster.remotes.*
import lobster.remotes.CachedTest.CountingPerRequestMock
import munit.CatsEffectSuite
import scala.concurrent.duration.*

class StoreCompositionTest extends CatsEffectSuite:
  private def memory     = Memory.make(StoreStrategyDesc.Memory(1024))
  private def singleSlot = StoreBackpressure.make(Some(StoreBackpressureDesc(1)))

  private def cached(store: StoreStrategy, node: Remote): Resource[IO, RemoteClient] =
    Cached.resource(node, store, 1.minute, "cache").map(RemoteClient(_))

  private def batch(calls: (Int, String)*): RPCRequest =
    val wires = calls.toList.map((id, method) => Fixtures.mkJrpcRequest(method, id))
    RPCRequest(WireBody.Built(RequestBody.multiple(NonEmptyList.fromListUnsafe(wires))))

  private def answers(calls: (Int, String)*): Set[Json] =
    calls.map((id, method) => CompletedResponse.simpleMockWithID(RequestID.Num(id), method).body.head).toSet

  test("a saturated store bypasses warm reads and writes without changing the batch response") {
    val asked = AtomicInteger(0)
    singleSlot.flatMap { limit =>
      Memory.resource(StoreStrategyDesc.Memory(1024), backpressure = limit).use { store =>
        cached(store, CountingPerRequestMock(asked)).use { client =>
          for
            _      <- client.process(batch(0 -> "a"))
            answer <- limit.permit
              .use { admitted =>
                assert(admitted)
                client.process(batch(1 -> "a", 2 -> "b", 3 -> "a"))
              }
              .timeout(2.seconds)
            found <- store.getAll(List(Store.Key("a", None), Store.Key("b", None)))
          yield
            assertEquals(answer.body.toSet, answers(1 -> "a", 2 -> "b", 3 -> "a"))
            assertEquals(asked.get(), 3)
            assertEquals(found.keySet, Set(Store.Key("a", None)))
        }
      }
    }
  }

  test("admission releases the slot after failure and cancellation and never releases a refused slot") {
    for
      limit     <- singleSlot
      _         <- limit.read(IO.raiseError[Unit](new IllegalStateException)).attempt
      result    <- limit.read(limit.read(IO.unit) *> limit.read(IO.unit))
      _         <- limit.read(IO.canceled).background.use(_.flatMap(outcome => IO(assert(outcome.isCanceled))))
      recovered <- limit.read(IO.unit)
    yield
      assert(result.exists(_.isLeft))
      assertEquals(recovered, Right(()))
  }

  test("time spent in write admission counts against the original TTL") {
    val store   = memory
    val delayed = new StoreStrategy:
      export store.getAll
      export store.healthCheck
      def put(key: Store.Key, response: => StoredResponse) = IO.sleep(50.millis) *> store.put(key, response)
    for
      _ <- Cached
        .resource(CountingPerRequestMock(AtomicInteger(0)), delayed, 10.millis, "cache")
        .use { cache =>
          cache(batch(1 -> "a")).drain
        }
      found <- store.getAll(List(Store.Key("a", None)))
    yield assert(found.isEmpty)
  }

  test("Memory skips expired writes and entries whose upstream name exceeds the store budget") {
    val bytes    = """{"result":1}""".getBytes("UTF-8")
    val response = ResponseStream.Materialized(Chunk.array(bytes))
    val entry    = Store.Entry(response)
    val key      = Store.Key("a", None)
    Memory.resource(StoreStrategyDesc.Memory(bytes.length.toLong)).use { memory =>
      for
        _     <- memory.put(key, StoredResponse(entry, 1.minute.fromNow))
        _     <- memory.put(key, StoredResponse(Store.Entry(response.copy(upstream = Some("node"))), 1.minute.fromNow))
        _     <- memory.put(key, StoredResponse(entry.copy(writtenBy = "expired"), (-1).second.fromNow))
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

  test("Cache retains the ID-free array and upstream name through backpressure") {
    val bytes = """{"jsonrpc":"2.0", "result": {"value": 42}, "id":1}""".getBytes("UTF-8")
    val node  = new Remote:
      override val healthCheck: Check            = Check.always
      def apply(req: RPCRequest): ResponseStream =
        ResponseStream.decode(Stream.chunk(Chunk.array(bytes)), Version.V2, Some("node"))
    val key = Store.Key("a", None)
    Resource
      .eval(singleSlot)
      .flatMap(limit => Memory.resource(StoreStrategyDesc.Memory(1024), backpressure = limit))
      .use { store =>
        cached(store, node).use { client =>
          for
            _     <- client.process(batch(1 -> "a"))
            entry <- store.getAll(List(key)).map(_(key))
            parts <- client
              .remote(CachedTest.httpRequestOf(Fixtures.mkJrpcRequest("a", 42)))
              .encode(Shape.Single)
              .compile
              .toList
            replay <- client.process(batch(42 -> "a"))
          yield
            val saved = entry.response.bytes.toArraySlice
            assertEquals(new String(saved.toArray, "UTF-8"), """{"jsonrpc":"2.0", "result": {"value": 42}}""")
            assertEquals(entry.response.upstream, Some("node"))
            assertEquals(parts.size, 2)
            assertEquals(new String(parts.head.toArray, "UTF-8"), "{\"id\":42,")
            assert(parts.last.toArraySlice.values eq saved.values)
            assertEquals(replay.body.head.hcursor.get[Int]("id"), Right(42))
            assertEquals(replay.body.head.hcursor.downField("result").get[Int]("value"), Right(42))
        }
      }
  }

  test("Memory retains only the selected object from a batch") {
    val bytes = """[{"id":1,"result":1},{"id":2,"result":2}]""".getBytes("UTF-8")
    val store = memory
    val key   = Store.Key("a", None)
    for
      first <- ResponseStream
        .decode(Stream.chunk(Chunk.array(bytes)), Version.V2, None)
        .collectSuccessful(1024)
        .compile
        .toList
        .map(_.head.materialize.getOrElse(fail("invalid first response")))
      _ = assertEquals(new String(first.bytes.toArray, "UTF-8"), """{"result":1}""")
      _     <- store.put(key, StoredResponse(Store.Entry(first), 1.minute.fromNow))
      saved <- store.getAll(List(key)).map(_(key).response.bytes.toArraySlice)
    yield
      assertEquals(saved.values.length, first.bytes.size)
      assertEquals(saved.toList, first.bytes.toList)
  }

  test("identical concurrent misses read independently but share one upstream call and one write") {
    val asked = AtomicInteger(0)
    val base  = memory
    TestControl.executeEmbed(for
      calls <- IO.ref(List.empty[String])
      store = new StoreStrategy:
        export base.healthCheck
        def getAll(keys: List[Store.Key]) = calls.update("get" :: _) *> base.getAll(keys)
        // Keep the miss in flight until all requests have joined in virtual time.
        def put(key: Store.Key, response: => StoredResponse) =
          IO.sleep(20.millis) *> calls.update("put" :: _) *> base.put(key, response)
      _ <- cached(store, CountingPerRequestMock(asked)).use { client =>
        List.range(0, 50).parTraverse_(id => client.process(batch(id -> "a")))
      }
      operations <- calls.get
    yield
      assertEquals(operations.reverse, List.fill(50)("get") :+ "put")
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

  test("an unhealthy store receives no operations and does not affect the upstream answer") {
    for
      calls <- IO.ref(0)
      down = new StoreStrategy:
        val healthCheck                                      = Check.never
        def getAll(keys: List[Store.Key])                    = calls.update(_ + 1).as(Map.empty[Store.Key, Store.Entry])
        def put(key: Store.Key, response: => StoredResponse) = calls.update(_ + 1)
      answer <- cached(down, CountingPerRequestMock(AtomicInteger(0)))
        .use(_.process(batch(1 -> "a")))
      count <- calls.get
    yield
      assertEquals(count, 0)
      assertEquals(answer.body.toSet, answers(1 -> "a"))
  }
