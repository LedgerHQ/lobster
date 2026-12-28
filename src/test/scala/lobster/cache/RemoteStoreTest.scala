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
import fs2.Stream
import java.util.concurrent.atomic.AtomicInteger
import lobster.desc.RemoteDesc
import lobster.remotes.*
import lobster.remotes.CachedTest.CountingPerRequestMock
import munit.CatsEffectSuite
import scala.concurrent.duration.*

/**
 * A `Cache` whose store is a remote like any other, with and without blocks in front of it.
 */
class RemoteStoreTest extends CatsEffectSuite {

  private final class FakeStore(
      rows: Ref[IO, Map[(String, String), StoredResponse]],
      val reads: Ref[IO, Int],
      val failing: Ref[IO, Boolean],
      override val healthCheck: Check
  ) extends Remote:
    def methods: IO[Set[String]] = rows.get.map(_.keySet.map(_._2))

    def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      val cache  = req.store.fold("")(_.cacheName)
      val answer = failing.get.flatMap {
        case true =>
          val error = JrpcErrors.internalError("down")
          IO.pure(req.body.toList.map(call => ResponseFrame.transportErrorResponse(call.id, error, "down")))
        case false =>
          req.store.flatMap(_.keep) match
            case Some(response) =>
              rows.update(_ + ((cache, req.body.values.head.method.value) -> response)).as(Nil)
            case None =>
              reads.update(_ + 1) *> IO.sleep(20.millis) *> rows.get.map(kept =>
                req.body.toList.flatMap(call =>
                  kept.get((cache, call.method.value)).fold(List(ResponseFrame.emptyResponse(call.id))) { response =>
                    ResponseFrame.withId(response.entry.bytes, response.entry.bounds, call.id).toList
                  }
                )
              )
      }
      Stream.eval(answer).flatMap(Stream.emits)

  private def fakeStore(health: Check = Check.always): IO[FakeStore] =
    (IO.ref(Map.empty[(String, String), StoredResponse]), IO.ref(0), IO.ref(false)).mapN(FakeStore(_, _, _, health))

  private def cached(store: Remote, node: Remote, name: String = "cache"): Resource[IO, RemoteClient] =
    RemoteStore
      .resource(store)
      .flatMap(Cached.resource(node, _, 1.minute, name))
      .map(RemoteClient(_))

  private def batch(calls: (Int, String)*): RPCRequest =
    val wires = calls.toList.map((id, method) => Fixtures.mkJrpcRequest(method, id))
    RPCRequest(WireBody.Built(RequestBody.multiple(NonEmptyList.fromListUnsafe(wires))))

  private def answers(calls: (Int, String)*): Set[io.circe.Json] =
    calls.map((id, method) => CompletedResponse.simpleMockWithID(RequestID.Num(id), method).body.head).toSet

  private def eventually[A](io: IO[A])(ok: A => Boolean): IO[A] =
    io.flatMap(a => if ok(a) then IO.pure(a) else IO.sleep(5.millis) *> eventually(io)(ok)).timeout(5.seconds)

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

  test("two caches that use the same store do not share their responses") {
    val asked = AtomicInteger(0)
    val node  = CountingPerRequestMock(asked)
    for
      store <- fakeStore()
      _     <- (cached(store, node, "one"), cached(store, node, "two")).tupled.use { (one, two) =>
        one.process(batch(1 -> "a")) *> eventually(store.methods)(_ == Set("a")) *> two.process(batch(1 -> "a"))
      }
    yield assertEquals(asked.get(), 2)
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

  test("a Switch in front of two stores reads and writes the same one") {
    val asked = AtomicInteger(0)
    for
      (blocks, others) <- (fakeStore(), fakeStore()).tupled
      switch = Switch.method(IndexedSeq(RpcMethod("block") -> blocks), others, SwitchHealthMode.AllHealthy)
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
    val memory = MemoryRemote.make(RemoteDesc.Memory(1024 * 1024))
    for
      store <- fakeStore()
      switch = Switch.method(IndexedSeq(RpcMethod("hot") -> memory), store, SwitchHealthMode.AllHealthy)
      _ <- cached(switch, CountingPerRequestMock(asked)).use { client =>
        for
          _      <- client.process(batch(1 -> "hot", 2 -> "cold"))
          _      <- eventually(store.methods)(_ == Set("cold"))
          _      <- eventually(memory.getAll(List(ResponseCache.Key("cache", "hot", None))))(_.nonEmpty)
          answer <- client.process(batch(3 -> "hot", 4 -> "cold"))
        yield assertEquals(answer.body.toSet, answers(3 -> "hot", 4 -> "cold"))
      }
    yield assertEquals(asked.get(), 2)
  }

  test("a method that a MethodFilter refuses is not stored, and still goes to the node") {
    for
      store <- fakeStore()
      filter = MethodFilter(store, MethodFilterMode.Allow, List("a"))
      _ <- cached(filter, CountingPerRequestMock(AtomicInteger(0))).use { client =>
        for
          answer <- client.process(batch(1 -> "a", 2 -> "b"))
          _      <- eventually(store.methods)(_.nonEmpty)
          _      <- IO.sleep(50.millis)
          kept   <- store.methods
        yield
          assertEquals(answer.body.toSet, answers(1 -> "a", 2 -> "b"))
          assertEquals(kept, Set("a"))
      }
    yield ()
  }

  test("a Cache used as a store lets the calls of the other Cache through") {
    val asked = AtomicInteger(0)
    for
      store <- fakeStore()
      memory = MemoryRemote.make(RemoteDesc.Memory(1024 * 1024))
      _ <- Cached.resource(store, memory, 1.minute, "memory").use { nested =>
        cached(nested, CountingPerRequestMock(asked)).use { client =>
          for
            _      <- client.process(batch(1 -> "a"))
            _      <- eventually(store.methods)(_ == Set("a"))
            answer <- client.process(batch(2 -> "a"))
          yield assertEquals(answer.body.toSet, answers(2 -> "a"))
        }
      }
    yield assertEquals(asked.get(), 1)
  }
}
