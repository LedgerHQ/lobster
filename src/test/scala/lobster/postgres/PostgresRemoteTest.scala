// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.postgres

import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Chunk
import io.circe.Json
import io.circe.syntax.*
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import java.sql.Connection
import java.util.concurrent.atomic.AtomicInteger
import lobster.CompletedResponse
import lobster.Fixtures
import lobster.RemoteClient
import lobster.RequestID
import lobster.StoreCall
import lobster.cache.RemoteStore
import lobster.cache.ResponseCache.Entry
import lobster.cache.ResponseCache.Key
import lobster.desc.*
import lobster.remotes.Cached
import lobster.remotes.CachedTest
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Using

/**
 * Runs against a real Postgres 17, started from the binaries of `embedded-postgres` (no Docker).
 */
class PostgresRemoteTest extends CatsEffectSuite {

  private def startPostgres(port: Int = 0): Resource[IO, EmbeddedPostgres] =
    Resource.make(IO.blocking(EmbeddedPostgres.builder().setPort(port).start()))(pg => IO.blocking(pg.close()))

  private val database = ResourceSuiteLocalFixture("postgres", startPostgres())

  override def munitFixtures = List(database)

  private val tables = AtomicInteger(0)

  private def newTable(): String = s"cache_${tables.incrementAndGet()}"

  private def descOf(port: Int, table: String): RemoteDesc.Postgresql =
    RemoteDesc.Postgresql(
      name = "db",
      connectionUri = PostgresUri.parse(s"postgresql://postgres@localhost:$port/postgres").fold(fail(_), identity),
      network = "evm:1",
      table = table,
      maxConns = 4,
      maxBytes = 1024L * 1024 * 1024,
      getTimeout = 1.second,
      setTimeout = 2.seconds
    )

  private def descOf(table: String): RemoteDesc.Postgresql = descOf(database().getPort, table)

  // What a `Cache` sees of the remote.
  private final class Store(remote: PostgresRemote, val cache: RemoteStore):
    export cache.getAll
    export cache.put
    export remote.cleanUp
    export remote.pending

  private def open(desc: RemoteDesc.Postgresql): Resource[IO, Store] =
    PostgresRemote
      .resource(desc)
      .flatMap(remote => RemoteStore.resource(remote, 64L * 1024 * 1024).map(Store(remote, _)))

  private def sql[A](run: Connection => A): IO[A] =
    IO.blocking(Using.resource(database().getPostgresDatabase.getConnection)(run))

  private def count(table: String): IO[Int] =
    sql { c =>
      Using.resource(c.createStatement()) { s =>
        val rows = s.executeQuery(s"SELECT count(*) FROM \"$table\"")
        rows.next()
        rows.getInt(1)
      }
    }

  private def eventually[A](io: IO[A])(ok: A => Boolean): IO[A] =
    io.attempt
      .flatMap {
        case Right(a) if ok(a) => IO.pure(a)
        case _                 => IO.sleep(20.millis) *> eventually(io)(ok)
      }
      .timeout(20.seconds)

  private def key(method: String, params: Json*): Key = Key("cache", method, Some(Json.fromValues(params)))

  private def responseOf(result: String): Array[Byte] = s"""{"id":7,"result":"$result"}""".getBytes("UTF-8")

  private val idBounds = (1, 7)
  private val bytes    = responseOf("é")

  // The remote answers with the id of the call, so the id is not the stored one.
  private def withoutId(entry: Entry): List[Byte] =
    (entry.bytes.take(entry.bounds._1) ++ entry.bytes.drop(entry.bounds._2)).toList

  extension (cache: Store)
    private def store(key: Key, ttl: FiniteDuration = 1.minute, metadata: Option[Chunk[Byte]] = None) =
      cache.put(key, bytes, idBounds, ttl, metadata)

    // Writes are in the background, and the first ones are dropped until the store is online.
    private def stored(key: Key, ttl: FiniteDuration = 1.minute): IO[Unit] =
      eventually(cache.store(key, ttl) *> cache.getAll(List(key)))(_.nonEmpty).void

  private def assertEntry(entry: Option[Entry], metadata: Option[Chunk[Byte]] = None): Unit =
    assertEquals(
      entry.map(e => (withoutId(e), e.bounds, e.metadata)),
      Some((withoutId(Entry(bytes, idBounds)), idBounds, metadata))
    )

  test("two instances share the responses, with their id position and metadata") {
    val table    = newTable()
    val metadata = Some(Chunk.array(",\"x\":1".getBytes("UTF-8")))
    val (a, b)   = (key("eth_a", "0x1".asJson), key("eth_b"))
    (open(descOf(table)), open(descOf(table))).tupled.use { (one, two) =>
      for
        _     <- one.stored(a)
        _     <- one.store(b, metadata = metadata)
        found <- eventually(two.getAll(List(a, b, key("eth_c"))))(_.size == 2)
      yield
        assertEntry(found.get(a))
        assertEntry(found.get(b), metadata)
    }
  }

  test("a new response replaces the old one") {
    val k = key("eth_a")
    open(descOf(newTable())).use { cache =>
      for
        _     <- cache.stored(k)
        _     <- cache.put(k, responseOf("new"), idBounds, 1.minute, None)
        found <- eventually(cache.getAll(List(k)))(_.get(k).exists(_.bytes.length == responseOf("new").length))
      yield assertEquals(withoutId(found(k)), withoutId(Entry(responseOf("new"), idBounds)))
    }
  }

  test("networks, cache names, methods, params and metadata do not mix") {
    val table = newTable()
    val k     = key("eth_a", "0x1".asJson)
    val other = List(
      k.copy(cacheName = "other"),
      k.copy(method = "eth_b"),
      k.copy(params = None),
      k.copy(params = Some(Json.arr("0x2".asJson))),
      k.copy(metadata = Map("tier" -> "pro"))
    )
    (open(descOf(table)), open(descOf(table).copy(network = "evm:137"))).tupled.use { (eth, polygon) =>
      for
        _            <- polygon.stored(key("warm-up"))
        _            <- eth.stored(k)
        sameNetwork  <- eth.getAll(other)
        otherNetwork <- polygon.getAll(List(k))
      yield
        assertEquals(sameNetwork.keySet, Set.empty[Key])
        assertEquals(otherNetwork.keySet, Set.empty[Key])
    }
  }

  private def rowKey(network: String, cacheName: String, method: String, params: Option[Json]): String =
    val call = Fixtures.mkJrpcRequest(method, 1).copy(params = params)
    PostgresRemote.keyOf(network, CachedTest.httpRequestOf(call).copy(store = Some(StoreCall(cacheName))), call)

  test("a network and a cache name that contain the separator do not mix with others") {
    assertNotEquals(rowKey("evm:1", "archive:cache", "m", None), rowKey("evm:1:archive", "cache", "m", None))
  }

  test("a table can have the name of an SQL keyword, or capital letters") {
    List("order", "Lobster_Cache").traverse_ { table =>
      open(descOf(table))
        .use(cache => cache.stored(key("eth_a")) *> cache.cleanUp *> count(table))
        .assertEquals(1)
    }
  }

  test("a large read stops after 16 MiB, and a response larger than that is still found") {
    val large = responseOf("x" * (7 * 1024 * 1024))
    val huge  = responseOf("x" * (20 * 1024 * 1024))
    val keys  = List("a", "b", "c").map(key(_))
    val desc  = descOf(newTable()).copy(getTimeout = 10.seconds, setTimeout = 10.seconds)
    open(desc).use { cache =>
      def storeBytes(k: Key, value: Array[Byte]) =
        cache.put(k, value, idBounds, 1.minute, None) *> eventually(cache.getAll(List(k)))(_.nonEmpty)
      for
        _     <- cache.stored(key("warm-up"))
        _     <- keys.traverse_(storeBytes(_, large))
        _     <- storeBytes(key("huge"), huge)
        batch <- cache.getAll(keys)
        mixed <- cache.getAll(List(keys.head, key("huge")))
        alone <- cache.getAll(List(key("huge")))
      yield
        assertEquals(batch.size, 2)
        assertEquals(mixed.keySet, Set(keys.head))
        assertEquals(alone.values.map(_.bytes.length).toList, List(huge.length))
    }
  }

  test("a row key does not depend on the order of object fields, and hides unsafe method names") {
    def row(method: String, params: Json*) = rowKey("evm:1", "cache", method, Some(Json.fromValues(params)))
    assertEquals(row("m", Json.obj("a" := 1, "b" := 2)), row("m", Json.obj("b" := 2, "a" := 1)))
    assert(row("eth_call").startsWith("evm:1:cache:eth_call:"))
    assert(row("a\u0000b").startsWith("evm:1:cache:other:"))
    assert(row("x" * 10_000).length < 100)
    assertNotEquals(row("a\u0000b"), row("a\u0000c"))
    assertNotEquals(row("m", "\ud800".asJson), row("m", "?".asJson))
    assertNotEquals(rowKey("evm:1", "cache", "m", None), rowKey("evm:1", "cache", "m", Some(Json.Null)))
  }

  test("a method name that Postgres cannot store as text is cached like the others") {
    open(descOf(newTable())).use(_.stored(key("a\u0000b")))
  }

  test("an expired response is a miss, and cleanUp deletes only the expired rows") {
    val table         = newTable()
    val (short, long) = (key("short"), key("long"))
    open(descOf(table)).use { cache =>
      for
        _     <- cache.stored(long)
        _     <- cache.stored(short, ttl = 300.millis)
        _     <- eventually(cache.getAll(List(short)))(_.isEmpty)
        rows  <- count(table)
        _     <- cache.cleanUp
        after <- count(table)
        found <- cache.getAll(List(short, long))
      yield
        assertEquals((rows, after), (2, 1))
        assertEquals(found.keySet, Set(long))
    }
  }

  test("over maxBytes, cleanUp deletes the oldest responses first") {
    val table = newTable()
    val keys  = List(3, 2, 1).map(age => age -> key(s"age_$age"))
    open(descOf(table).copy(maxBytes = 2500)).use { cache =>
      for
        _ <- keys.traverse_ { (_, k) =>
          eventually(cache.put(k, Array.fill(1000)('x'.toByte), (0, 1), 1.hour, None) *> cache.getAll(List(k)))(
            _.nonEmpty
          )
        }
        _ <- sql { c =>
          Using.resource(c.createStatement()) { s =>
            keys.foreach { (age, _) =>
              s.executeUpdate(
                s"UPDATE $table SET created_at = now() - interval '$age min' WHERE key LIKE '%:age_$age:%'"
              )
            }
          }
        }
        _      <- cache.cleanUp
        found  <- cache.getAll(keys.map(_._2))
        _      <- cache.cleanUp
        stable <- count(table)
      yield
        assertEquals(found.keySet.map(_.method), Set("age_2", "age_1"))
        assertEquals(stable, 2)
    }
  }

  test("the table is UNLOGGED, and a second start keeps its rows") {
    val table = newTable()
    val k     = key("eth_a")
    for
      _    <- open(descOf(table)).use(_.stored(k))
      kind <- sql { c =>
        Using.resource(c.createStatement()) { s =>
          val rows = s.executeQuery(s"SELECT relpersistence FROM pg_class WHERE relname = '$table'")
          rows.next()
          rows.getString(1)
        }
      }
      found <- open(descOf(table)).use(cache => eventually(cache.getAll(List(k)))(_.nonEmpty))
    yield
      assertEquals(kind, "u")
      assertEntry(found.get(k))
  }

  test("instances that start together create the table once") {
    val table = newTable()
    List.fill(6)(open(descOf(table))).sequence.use(_.parTraverse_(_.stored(key("eth_a"))))
  }

  test("a read over getTimeout is a miss, and the next read uses the database again") {
    val table = newTable()
    val k     = key("eth_a")
    open(descOf(table).copy(getTimeout = 300.millis)).use { cache =>
      for
        _    <- cache.stored(k)
        slow <- sql { c =>
          c.setAutoCommit(false)
          Using.resource(c.createStatement())(s => { val _ = s.execute(s"LOCK TABLE $table") })
          val read = cache.getAll(List(k)).timed.unsafeRunSync()(using munitIORuntime)
          c.rollback()
          read
        }
        found <- cache.getAll(List(k))
      yield
        assertEquals(slow._2.size, 0)
        assert(slow._1 < 1.second, slow._1.toString)
        assertEntry(found.get(k))
    }
  }

  test("a write that fails does not stop the reads") {
    val table = newTable()
    val k     = key("eth_a")
    open(descOf(table)).use { cache =>
      for
        _ <- cache.stored(k)
        _ <- sql { c =>
          Using.resource(c.createStatement()) { s =>
            s.execute(s"ALTER TABLE $table ADD CONSTRAINT full_disk CHECK (key LIKE '%eth_a%')")
          }
        }
        _     <- List.range(0, 20).traverse_(i => cache.store(key(s"eth_b$i")))
        found <- cache.getAll(List(k)).replicateA(20)
        _     <- eventually(cache.pending)(_ == 0L)
        rows  <- count(table)
      yield
        assert(found.forall(_.contains(k)))
        assertEquals(rows, 1)
    }
  }

  test("a write does not wait for the database") {
    val table = newTable()
    open(descOf(table)).use { cache =>
      for
        _    <- cache.stored(key("eth_a"))
        time <- sql { c =>
          c.setAutoCommit(false)
          Using.resource(c.createStatement())(s => { val _ = s.execute(s"LOCK TABLE $table") })
          val elapsed = cache.store(key("eth_b")).timed.unsafeRunSync()(using munitIORuntime)._1
          c.rollback()
          elapsed
        }
        _ <- eventually(cache.getAll(List(key("eth_b"))))(_.nonEmpty)
      yield assert(time < 100.millis, time.toString)
    }
  }

  test("over 64 MiB of pending writes, new responses are not kept") {
    val table = newTable()
    val big   = Array.fill(30 * 1024 * 1024)('x'.toByte)
    open(descOf(table).copy(setTimeout = 10.seconds)).use { cache =>
      for
        _       <- cache.stored(key("eth_a"))
        pending <- sql { c =>
          c.setAutoCommit(false)
          Using.resource(c.createStatement())(s => { val _ = s.execute(s"LOCK TABLE $table") })
          val size = (List("b", "c", "d").traverse_(m => cache.put(key(m), big, (0, 1), 1.minute, None)) *>
            IO.sleep(300.millis) *> cache.pending).unsafeRunSync()(using munitIORuntime)
          c.rollback()
          size
        }
        _    <- eventually(cache.pending)(_ == 0L)
        rows <- count(table)
      yield
        assertEquals(pending, 2L * big.length)
        assertEquals(rows, 3)
    }
  }

  test("a response that expired before its turn is not written") {
    val table = newTable()
    // One connection, so one write at a time.
    open(descOf(table).copy(maxConns = 1, setTimeout = 5.seconds)).use { cache =>
      for
        _ <- cache.stored(key("eth_a"))
        _ <- sql { c =>
          c.setAutoCommit(false)
          Using.resource(c.createStatement())(s => { val _ = s.execute(s"LOCK TABLE $table") })
          (cache.store(key("first")) *> IO.sleep(100.millis) *> cache.store(key("late"), ttl = 200.millis) *>
            cache.store(key("last")) *> IO.sleep(500.millis)).unsafeRunSync()(using munitIORuntime)
          c.rollback()
        }
        _    <- eventually(cache.getAll(List(key("last"))))(_.nonEmpty)
        rows <- count(table)
      yield assertEquals(rows, 3)
    }
  }

  test("starts without the database, then follows it when it comes, goes and comes back empty") {
    val k = key("eth_a")
    for
      port <- IO.blocking(Using.resource(java.net.ServerSocket(0))(_.getLocalPort))
      _    <- open(descOf(port, "cache")).use { cache =>
        for
          before <- cache.getAll(List(k)).timed
          _      <- startPostgres(port).use(_ => cache.stored(k))
          _      <- eventually(cache.getAll(List(k)).timed)((time, found) => found.isEmpty && time < 50.millis)
          _      <- startPostgres(port).use(_ => cache.stored(k))
        yield
          assertEquals(before._2.size, 0)
          assert(before._1 < 100.millis, before._1.toString)
      }
    yield ()
  }

  test("a second Lobster answers from the database, with the id of its own caller") {
    val table = newTable()

    // The warm-up makes sure that both stores are online.
    def lobster(result: Int): Resource[IO, RemoteClient] =
      open(descOf(table))
        .evalTap(_.stored(key("warm-up")))
        .flatMap(store =>
          Cached.resource(CachedTest.CountingMock(AtomicInteger(0), result), store.cache, 1.minute, "cache")
        )
        .map(RemoteClient(_))

    def call(client: RemoteClient, id: Int): IO[CompletedResponse] =
      client.process(CachedTest.httpRequestOf(Fixtures.mkJrpcRequest("eth_chainId", id)))

    (lobster(42), lobster(43)).tupled.use { (first, second) =>
      for
        _      <- call(first, 1)
        _      <- eventually(count(table))(_ == 2)
        answer <- call(second, 99)
      yield assertEquals(answer, CompletedResponse.simpleMockWithID(RequestID.Num(99), 42))
    }
  }
}
