// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Chunk
import io.circe.Json
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import java.nio.charset.StandardCharsets.UTF_8
import java.sql.Connection
import java.util.concurrent.atomic.AtomicInteger
import lobster.desc.PostgresUri
import lobster.desc.StoreStrategyDesc
import lobster.remotes.Store.Entry
import lobster.remotes.Store.Key
import org.typelevel.otel4s.sdk.testkit.metrics.MetricsTestkit
import scala.concurrent.duration.*
import scala.util.Using

class PostgresqlTest extends munit.CatsEffectSuite:
  private def start(port: Int): Resource[IO, EmbeddedPostgres] =
    Resource.make(IO.blocking(EmbeddedPostgres.builder().setPort(port).start()))(pg => IO.blocking(pg.close()))

  private val database       = ResourceSuiteLocalFixture("postgres", start(0))
  override def munitFixtures = List(database)

  private val tables = AtomicInteger(0)

  private def config(table: String, port: Int = database().getPort): StoreStrategyDesc.Postgresql =
    val uri = PostgresUri.parse(s"postgresql://postgres@localhost:$port/postgres").fold(fail(_), identity)
    StoreStrategyDesc.Postgresql(uri, "evm:1", table, 4, 2.seconds, 5.seconds)

  private def connect(pg: EmbeddedPostgres): Resource[IO, Connection] =
    Resource.fromAutoCloseable(IO.blocking(pg.getPostgresDatabase.getConnection))

  private def connection: Resource[IO, Connection] = connect(database())

  private def run(c: Connection, sql: String): IO[Unit] =
    IO.blocking(Using.resource(c.createStatement())(_.execute(sql))).void

  private def create(table: String, pg: EmbeddedPostgres = database()): IO[Unit] = connect(pg).use(c =>
    run(
      c,
      s"""CREATE UNLOGGED TABLE "$table" (
       |  key TEXT PRIMARY KEY, value BYTEA NOT NULL, id_from INT NOT NULL, id_to INT NOT NULL,
       |  metadata BYTEA, expires_at TIMESTAMPTZ NOT NULL
       |); CREATE INDEX ON "$table" (expires_at)""".stripMargin
    )
  )

  private def fresh: Resource[IO, StoreStrategyDesc.Postgresql] = Resource.eval {
    val table = s"Cache_${tables.incrementAndGet()}"
    create(table).as(config(table))
  }

  private def eventually[A](action: IO[A])(ready: A => Boolean): IO[A] =
    def loop: IO[A] = action.flatMap(a => if ready(a) then IO.pure(a) else IO.sleep(20.millis) *> loop)
    loop.timeout(15.seconds)

  private def open(pg: StoreStrategyDesc.Postgresql): Resource[IO, Postgresql] =
    Postgresql.resource("db", pg).evalTap(store => eventually(store.healthCheck.get)(identity))

  private val key   = Key("eth_chainId", None)
  private val entry =
    Entry("""{"id":7,"result":"é"}""".getBytes(UTF_8), (1, 7), Some(Chunk.array(",\"x\":1".getBytes(UTF_8))))

  private def put(store: StoreStrategy, k: Key, value: Entry = entry, ttl: FiniteDuration = 1.minute): IO[Unit] =
    IO.defer(store.put(k, StoredResponse(value, ttl.fromNow)))

  private def hit(store: StoreStrategy, k: Key): IO[Entry] = eventually(store.getAll(List(k)))(_.contains(k)).map(_(k))

  test("store metrics follow the queued write through SQL completion, timeout and failure") {
    MetricsTestkit.inMemory[IO]().use { kit =>
      val measured = for
        meter <- Resource.eval(kit.meterProvider.get("test"))
        pg    <- fresh
        store <- Postgresql.resource("db", pg.copy(maxConns = 1, writeTimeout = 1.second), meter = meter)
        _     <- Resource.eval(eventually(store.healthCheck.get)(identity))
      yield (pg, store)
      measured.use { (pg, store) =>
        def metrics = kit.collectMetrics.map(_.toList)
        def writes  = metrics.map(ms =>
          MetricsProbe.counterPoints(ms, "lobster_store_operation_number").filter(_.attributes("operation") == "set")
        )
        for
          _ <- lock(pg.table).use { _ =>
            for
              _       <- put(store, key)
              _       <- eventually(waiting(pg.table))(identity)
              blocked <- metrics
              _ = assertEquals(MetricsProbe.counterPoints(blocked, "lobster_store_operation_number"), Nil)
              _ = assert(
                MetricsProbe.gaugePoints(blocked, "lobster_store_postgresql_pending_bytes").exists(_.value > 0)
              )
              _ <- eventually(writes)(_.exists(_.attributes.get("reason").contains("timeout")))
            yield ()
          }
          _ <- put(store, key)
          _ <- eventually(writes)(_.exists(_.attributes("outcome") == "success"))
          _ <- store.getAll(List(key, key.copy(method = "missing")))
          _ <- connection
            .use(c => run(c, s"""ALTER TABLE "${pg.table}" ADD CONSTRAINT reject_all CHECK (false) NOT VALID"""))
          _       <- put(store, key)
          results <- eventually(writes)(_.exists(_.attributes.get("reason").contains("sql")))
          ms      <- metrics
        yield
          assertEquals(results.map(_.value).sum, 3L)
          assert(results.forall(p => p.attributes("network") == "evm:1" && p.attributes("strategy") == "postgresql"))
          val ops = MetricsProbe.counterPoints(ms, "lobster_store_operation_number")
          assertEquals(
            ops.filter(_.attributes("operation") == "get").map(_.attributes("outcome")).toSet,
            Set("hit", "miss")
          )
          val durations = MetricsProbe.histogramPoints(ms, "lobster_store_operation_duration")
          assertEquals(
            durations.map(p => p.attributes -> p.value).toMap,
            ops.groupMapReduce(p => p.attributes - "method" - "reason")(_.value)(_ + _)
          )
      }
    }
  }

  test("two stores share the response, ID bounds and metadata through a quoted table") {
    val pg = config("order")
    create(pg.table) *> (open(pg), open(pg)).tupled.use { (writer, reader) =>
      for
        _     <- put(writer, key)
        found <- hit(reader, key)
      yield
        assertEquals(found.bytes.toList, entry.bytes.toList)
        assertEquals(found.bounds, entry.bounds)
        assertEquals(found.metadata, entry.metadata)
    }
  }

  test("Cache stores a fragmented response verbatim in PostgreSQL and replays it with another ID") {
    val bytes = """{"jsonrpc":"2.0", "result": {"label":"é", "value": 1.00}, "id":7}""".getBytes(UTF_8)
    val meta  = Chunk.array(""", "__metadata": {"origin":"node"}""".getBytes(UTF_8))
    val node  = new Remote:
      override val healthCheck: Check            = Check.always
      def apply(req: RPCRequest): ResponseStream =
        ResponseStream.decode(fs2.Stream.emits(bytes.toList).chunkN(3).unchunks, Version.V2, Some(meta))
    val resources = for
      pg    <- fresh
      db    <- open(pg)
      cache <- Cached.resource(node, Store(db), 1.minute, "cache")
    yield (db, cache)
    resources.use { (db, cache) =>
      def call(id: Int) = CachedTest.httpRequestOf(Fixtures.mkJrpcRequest(key.method, id))
      for
        _      <- cache(call(7)).drain
        saved  <- hit(db, key)
        replay <- RemoteClient(cache).process(call(123))
      yield
        assertEquals(saved.bytes.toList, bytes.toList)
        assertEquals(saved.metadata, Some(meta))
        assertEquals(replay.body.head.hcursor.get[Int]("id"), Right(123))
        assertEquals(replay.body.head.hcursor.downField("result").get[String]("label"), Right("é"))
    }
  }

  test("the network and store name isolate entries even when they contain colons") {
    fresh.use { pg =>
      val other   = pg.copy(network = "evm:1:archive")
      val archive = Postgresql.resource("archive:db", pg).evalTap(s => eventually(s.healthCheck.get)(identity))
      (archive, open(other), open(pg)).tupled.use { (a, b, c) =>
        for
          _        <- put(a, key)
          _        <- hit(a, key)
          cross    <- b.getAll(List(key))
          separate <- c.getAll(List(key))
          misses   <- a.getAll(
            List(key.copy(method = "other"), key.copy(params = Some(Json.Null)), key.copy(metadata = Map("x" -> "y")))
          )
        yield
          assertEquals(cross.size, 0)
          assertEquals(separate.size, 0)
          assertEquals(misses.size, 0)
      }
    }
  }

  test("object order does not affect the key and a method can contain a zero byte") {
    fresh.flatMap(open).use { store =>
      val fields = List("a" -> Json.True, "b" -> Json.False)
      val k      = key.copy(method = "x\u0000y", params = Some(Json.fromFields(fields)))
      put(store, k) *> hit(store, k.copy(params = Some(Json.fromFields(fields.reverse)))).void
    }
  }

  test("a direct reader and a differently named Cache replay the first response with their own caller IDs") {
    fresh.use { pg =>
      val upstream                                = AtomicInteger(0)
      def cache(store: StoreStrategy, value: Int) =
        Cached
          .resource(CachedTest.CountingMock(upstream, value), Store(store), 1.minute, s"cache-$value")
          .map(RemoteClient(_))
      def request(client: RemoteClient, id: Int) =
        client.process(CachedTest.httpRequestOf(Fixtures.mkJrpcRequest(key.method, id)))
      val clients = for
        a      <- open(pg)
        b      <- open(pg)
        first  <- cache(a, 42)
        second <- cache(b, 43)
      yield (writer = a, first = first, second = second, direct = RemoteClient(Store(b)))
      clients.use { c =>
        for
          _      <- request(c.first, 1)
          _      <- hit(c.writer, key)
          direct <- request(c.direct, 10)
          result <- request(c.second, 99)
        yield
          assertEquals(direct, CompletedResponse.simpleMockWithID(RequestID.Num(10), 42))
          assertEquals(result, CompletedResponse.simpleMockWithID(RequestID.Num(99), 42))
          assertEquals(upstream.get(), 1)
      }
    }
  }

  test("a batch counts the current row and only its first hit can exceed 16 MiB") {
    fresh.flatMap(pg => open(pg.copy(readTimeout = 10.seconds, writeTimeout = 10.seconds))).use { store =>
      val large                  = key.copy(method = "large")
      val huge                   = key.copy(method = "huge")
      def save(k: Key, mib: Int) =
        put(store, k, entry.copy(bytes = new Array[Byte](mib * 1024 * 1024))) *> hit(store, k).void
      for
        _     <- save(key, 9)
        _     <- save(large, 9)
        _     <- save(huge, 20)
        batch <- store.getAll(List(key, large))
        mixed <- store.getAll(List(key, huge))
        first <- store.getAll(List(key.copy(method = "missing"), huge, key))
      yield
        assertEquals(batch.keySet, Set(key))
        assertEquals(mixed.keySet, Set(key))
        assertEquals(first.keySet, Set(huge))
    }
  }

  private def lock(table: String): Resource[IO, IO[Unit]] = connection.evalMap { c =>
    IO.blocking(c.setAutoCommit(false)) *> run(c, s"""LOCK TABLE "$table" IN ACCESS EXCLUSIVE MODE""").as(
      IO.blocking(c.rollback())
    )
  }

  // Keep the lock until the database observes cancellation. A client timeout alone cannot satisfy this check.
  private def waiting(table: String, statement: String = ""): IO[Boolean] = connection.use { c =>
    IO.blocking {
      Using.resource(c.createStatement()) { s =>
        val rows = s.executeQuery(s"""SELECT EXISTS (SELECT FROM pg_stat_activity
        WHERE wait_event_type = 'Lock' AND query LIKE '$statement%"$table"%')""")
        rows.next()
        rows.getBoolean(1)
      }
    }
  }

  test("a read that waits past expiry becomes a miss") {
    fresh.use { pg =>
      open(pg.copy(readTimeout = 5.seconds)).use { store =>
        for
          _      <- put(store, key, ttl = 1.second)
          _      <- hit(store, key)
          result <- lock(pg.table).use { unlock =>
            (eventually(waiting(pg.table))(identity) *> IO.sleep(1100.millis) *> unlock).both(store.getAll(List(key)))
          }
        yield assertEquals(result._2.size, 0)
      }
    }
  }

  test("a timed out lookup falls back upstream, cancels the statement and frees the connection") {
    fresh.use { pg =>
      open(pg.copy(readTimeout = 400.millis, maxConns = 1)).use { store =>
        val request = CachedTest.httpRequestOf(Fixtures.mkJrpcRequest(key.method, 5))
        Cached.resource(CachedTest.CountingMock(AtomicInteger(0), 42), Store(store), 1.minute, "cache").use { cache =>
          for
            result <- lock(pg.table).use { _ =>
              val read     = waiting(pg.table, "SELECT")
              val canceled = eventually(read)(identity) *> eventually(read)(!_)
              (RemoteClient(cache).process(request), canceled).parTupled.timeout(2.seconds)
            }
            _ <- hit(store, key)
          yield assertEquals(result._1, CompletedResponse.simpleMockWithID(RequestID.Num(5), 42))
        }
      }
    }
  }

  test("a lookup timeout between probes retries every ID even when failover on a miss is disabled") {
    fresh.use { pg =>
      open(pg.copy(readTimeout = 300.millis)).use { store =>
        val calls    = AtomicInteger(0)
        val fallback = CachedTest.CountingMock(calls, 42)
        val client   = RemoteClient(Failover(Store(store), fallback, failoverOnEmptyResult = false))
        val ids      = List(5, 6)
        val body     = RequestBody.fromChunk(Chunk.from(ids.map(id => Fixtures.mkJrpcRequest(key.method, id))))
        lock(pg.table).use { _ =>
          for
            healthy <- store.healthCheck.get
            result  <- client.process(RPCRequest(WireBody.Built(body)))
          yield
            assert(healthy)
            assertEquals(calls.get(), 1)
            assertEquals(
              result.body.toSet,
              ids.flatMap(id => CompletedResponse.simpleMockWithID(RequestID.Num(id), 42).body).toSet
            )
        }
      }
    }
  }

  test("time spent preparing parameters before transmission cannot extend the original expiry") {
    fresh.use { pg =>
      open(pg).use { store =>
        // Materializing metadata happens after acquisition and before PostgreSQL receives the statement.
        val delayed = Chunk.from(new IndexedSeq[Byte]:
          def length: Int         = 2
          def apply(i: Int): Byte =
            if i == 0 then java.util.concurrent.locks.LockSupport.parkNanos(400.millis.toNanos)
            1.toByte)
        for
          start  <- IO.realTimeInstant
          _      <- put(store, key, entry.copy(metadata = Some(delayed)), 5.seconds)
          _      <- hit(store, key)
          expiry <- connection.use(c =>
            IO.blocking(Using.resource(c.createStatement()) { s =>
              val rows = s.executeQuery(s"""SELECT expires_at FROM "${pg.table}"""")
              rows.next()
              rows.getTimestamp(1).toInstant
            })
          )
        yield assert(!expiry.isAfter(start.plusMillis(5100)), s"$start -> $expiry")
      }
    }
  }

  test("writes return before the lock clears and the subsecond timeout cancels queued and active writes") {
    fresh.use { pg =>
      open(pg.copy(maxConns = 1, writeTimeout = 400.millis)).use { store =>
        val queued = key.copy(method = "queued")
        val live   = key.copy(method = "live")
        for
          _ <- lock(pg.table).use { _ =>
            put(store, key) *> eventually(waiting(pg.table))(identity) *> put(store, queued) *>
              IO.sleep(550.millis) *> eventually(waiting(pg.table))(!_).timeout(2.seconds)
          }
          _     <- put(store, live)
          _     <- hit(store, live)
          stale <- store.getAll(List(key, queued))
        yield assertEquals(stale.size, 0)
      }
    }
  }

  test("time in the writer queue counts against the response TTL") {
    fresh.use { pg =>
      open(pg.copy(maxConns = 1)).use { store =>
        val short = key.copy(method = "short")
        for
          _ <- lock(pg.table).use { _ =>
            put(store, key) *> eventually(waiting(pg.table))(identity) *> put(store, short, ttl = 200.millis) *> IO
              .sleep(350.millis)
          }
          _     <- hit(store, key)
          found <- store.getAll(List(short))
        yield assertEquals(found.size, 0)
      }
    }
  }

  test("a blocked write reserves space before another write can enter the queue") {
    fresh.use { pg =>
      MetricsProbe
        .collect { meter =>
          Postgresql
            .resource("db", pg.copy(maxConns = 1, writeTimeout = 10.seconds, readTimeout = 10.seconds), meter = meter)
            .evalTap(s => eventually(s.healthCheck.get)(identity))
            .use { store =>
              val large  = entry.copy(bytes = new Array[Byte](33 * 1024 * 1024))
              val second = key.copy(method = "second")
              val marker = key.copy(method = "marker")
              for
                _ <- lock(pg.table).use { _ =>
                  for
                    _ <- put(store, key, large)
                    _ <- eventually(waiting(pg.table))(identity)
                    _ <- put(store, second, large)
                    _ <- put(store, marker)
                  yield ()
                }
                _      <- hit(store, marker)
                missed <- store.getAll(List(second))
                _      <- put(store, second, large)
                found  <- hit(store, second)
              yield
                assertEquals(missed.size, 0)
                assertEquals(found.bytes.length, large.bytes.length)
            }
        }
        .map { ms =>
          val dropped = MetricsProbe
            .counterPoints(ms, "lobster_store_operation_number")
            .filter(_.attributes.get("reason").contains("capacity"))
          assertEquals(dropped.map(p => p.attributes("method") -> p.value), List("second" -> 1L))
        }
    }
  }

  test("new writes replace the value and a smaller reader skips oversized entries") {
    fresh.use { pg =>
      val limit = ResponseBufferLimit.fromBytes(32).fold(fail(_), identity)
      val small = Postgresql.resource("db", pg, limit).evalTap(s => eventually(s.healthCheck.get)(identity))
      (open(pg), small).tupled.use { (writer, reader) =>
        val larger = entry.copy(bytes = Array.fill[Byte](100)(1))
        for
          _       <- put(writer, key)
          _       <- hit(reader, key)
          _       <- put(writer, key, larger)
          _       <- eventually(writer.getAll(List(key)))(_.get(key).exists(_.bytes.length == 100))
          skipped <- reader.getAll(List(key))
        yield assertEquals(skipped.size, 0)
      }
    }
  }

  test("a database error only exposes the error type and SQLSTATE") {
    fresh.use { pg =>
      MetricsProbe
        .collect { meter =>
          Postgresql.resource("db", pg, meter = meter).evalTap(s => eventually(s.healthCheck.get)(identity)).use {
            store =>
              for
                _      <- connection.use(c => run(c, s"""DROP TABLE "${pg.table}""""))
                result <- store.getAll(List(key)).attempt
              yield assert(
                result.left.exists(e => e.getMessage == "PSQLException (SQLSTATE 42P01)" && e.getCause == null)
              )
          }
        }
        .map { ms =>
          val points = MetricsProbe.counterPoints(ms, "lobster_store_operation_number")
          assertEquals(
            points.map(p => (p.attributes("operation"), p.attributes("outcome"), p.attributes("reason"))),
            List(("get", "error", "sql"))
          )
        }
    }
  }

  test("cleanup removes multiple batches of expired rows and preserves live responses") {
    fresh.use { pg =>
      open(pg).use { store =>
        for
          _ <- put(store, key)
          _ <- hit(store, key)
          _ <- connection.use(c =>
            run(
              c,
              s"""INSERT INTO "${pg.table}" (key, value, id_from, id_to, expires_at)
          SELECT i::text, 'expired'::bytea, 1, 7, now() FROM generate_series(1, 10001) AS i"""
            )
          )
          _    <- store.cleanUp
          rows <- connection.use(c =>
            IO.blocking(Using.resource(c.createStatement()) { s =>
              val result = s.executeQuery(s"""SELECT count(*) FROM "${pg.table}"""")
              result.next()
              result.getInt(1)
            })
          )
          found <- store.getAll(List(key))
        yield
          assertEquals(rows, 1)
          assertEquals(found.keySet, Set(key))
      }
    }
  }

  test("the store recovers when PostgreSQL starts late and restarts with an empty database") {
    IO.blocking(Using.resource(java.net.ServerSocket(0))(_.getLocalPort)).flatMap { port =>
      val pg = config("recovery", port).copy(maxConns = 1)
      Postgresql.resource("recovery", pg).use { store =>
        def cycle = start(port).use { db =>
          for
            _     <- create(pg.table, db)
            _     <- eventually(store.healthCheck.get)(identity)
            empty <- store.getAll(List(key))
            _     <- put(store, key)
            _     <- hit(store, key)
          yield assertEquals(empty.size, 0)
        }
        for
          unavailable <- store.getAll(List(key)).attempt.timeout(1.second)
          _           <- cycle
          _           <- eventually(store.healthCheck.get)(!_)
          _           <- cycle
        yield assert(unavailable.isLeft)
      }
    }
  }

  test("startup succeeds without a table and the store recovers after table creation") {
    val pg = config("created_later")
    Postgresql.resource("db", pg).use { store =>
      for
        down        <- store.healthCheck.get
        unavailable <- store.getAll(List(key)).attempt.timeout(1.second)
        _           <- create(pg.table)
        _           <- eventually(store.healthCheck.get)(identity)
        _           <- put(store, key)
        _           <- hit(store, key)
      yield
        assert(!down)
        assert(unavailable.isLeft)
    }
  }
