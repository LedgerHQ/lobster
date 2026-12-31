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
import lobster.desc.StoreBackpressureDesc
import lobster.desc.StoreStrategyDesc
import lobster.postgresql.PostgresUri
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
       |  key TEXT PRIMARY KEY, value BYTEA NOT NULL, expires_at TIMESTAMPTZ NOT NULL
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
    Entry(
      ResponseStream.Materialized(Chunk.array("""{"result":"é"}""".getBytes(UTF_8)), Some("eth-primary"))
    )

  private def sizedEntry(size: Int): Entry =
    val bytes = Array.fill(size)(' '.toByte)
    val json  = entry.response.bytes
    json.dropRight(1).copyToArray(bytes, 0)
    bytes(size - 1) = '}'.toByte
    Entry(entry.response.copy(bytes = Chunk.array(bytes)))

  private def put(store: StoreStrategy, k: Key, value: Entry = entry, ttl: FiniteDuration = 1.minute): IO[Unit] =
    IO.defer(store.put(k, StoredResponse(value, ttl.fromNow)))

  private def hit(store: Postgresql, k: Key): IO[Entry] =
    eventually(store.getAll(List(k)))(_.contains(k)).map(_(k))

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

  List("order", "wanted", "excluded").foreach { name =>
    test(s"two stores share single and batch hits through a table named $name") {
      val pg = config(name)
      create(name) *> (open(pg), open(pg)).tupled.use { (writer, reader) =>
        for
          _      <- put(writer, key)
          single <- hit(reader, key).timeout(3.seconds)
          batch  <- reader.getAll(List(key, key.copy(method = "missing")))
        yield
          assertEquals(single, entry)
          assertEquals(batch, Map(key -> entry))
      }
    }
  }

  test("an unsupported value is a miss, other hits survive and a later write repairs the row") {
    fresh.use { pg =>
      open(pg).use { store =>
        val other         = key.copy(method = "other")
        val previousBuild = entry.copy(writtenBy = "previous")
        for
          _        <- put(store, key)
          _        <- hit(store, key)
          _        <- connection.use(c => run(c, s"""UPDATE "${pg.table}" SET value = set_byte(value, 7, 255)"""))
          _        <- put(store, other, previousBuild)
          _        <- hit(store, other)
          partial  <- store.getAll(List(key, other))
          _        <- put(store, key)
          repaired <- hit(store, key)
        yield
          assertEquals(partial, Map(other -> previousBuild))
          assertEquals(repaired, entry)
      }
    }
  }

  test("an older PostgreSQL cache format causes a miss and an upstream refill") {
    val calls   = AtomicInteger(0)
    val request = CachedTest.httpRequestOf(Fixtures.mkJrpcRequest(key.method, 99))
    fresh.use { pg =>
      open(pg).use { store =>
        Cached.resource(CachedTest.CountingMock(calls, 42), store, 1.minute, "cache").use { cache =>
          for
            _      <- put(store, key)
            _      <- hit(store, key)
            _      <- connection.use(c => run(c, s"""UPDATE "${pg.table}" SET value = set_byte(value, 7, 1)"""))
            result <- RemoteClient(cache).process(request)
            _      <- hit(store, key)
            again  <- RemoteClient(cache).process(request)
          yield
            assertEquals(result, CompletedResponse.simpleMockWithID(RequestID.Num(99), 42))
            assertEquals(again, result)
            assertEquals(calls.get(), 1)
        }
      }
    }
  }

  test("Cache removes the ID of a fragmented response and shares the PostgreSQL body on replay") {
    val bytes = """{"jsonrpc":"2.0", "result": {"label":"é", "value": 1.00}, "id":7}""".getBytes(UTF_8)
    val node  = new Remote:
      override val healthCheck: Check            = Check.always
      def apply(req: RPCRequest): ResponseStream =
        ResponseStream.decode(fs2.Stream.emits(bytes.toList).chunkN(3).unchunks, Version.V2, Some("node"))
    val resources = for
      pg    <- fresh
      db    <- open(pg)
      cache <- Cached.resource(node, db, 1.minute, "cache")
    yield (db, cache)
    resources.use { (db, cache) =>
      def call(id: Int) = CachedTest.httpRequestOf(Fixtures.mkJrpcRequest(key.method, id))
      for
        _      <- cache(call(7)).drain
        saved  <- hit(db, key)
        parts  <- cache(call(99)).encode(Shape.Single).compile.toList
        replay <- cache(call(123)).collectSuccessful(1024L).compile.lastOrError
      yield
        assertEquals(parts.size, 2)
        val suffix = parts.last.toArraySlice
        assert(suffix.offset > 1) // The stored header precedes the JSON in the same BYTEA.
        assertEquals(new String(parts.head.toArray, UTF_8), "{\"id\":99,")
        assertEquals(
          new String(saved.response.bytes.toArray, UTF_8),
          """{"jsonrpc":"2.0", "result": {"label":"é", "value": 1.00}}"""
        )
        assertEquals(saved.response.upstream, Some("node"))
        assertEquals(replay.upstream, saved.response.upstream)
        assertEquals(
          new String(replay.bytes, UTF_8),
          """{"id":123,"jsonrpc":"2.0", "result": {"label":"é", "value": 1.00}}"""
        )
    }
  }

  test("a large hit releases the only slot and connection before the client consumes the body") {
    val json    = "{\"result\":\"" + ("x" * (3 * 1024 * 1024)) + "\"}"
    val large   = Entry(ResponseStream.Materialized(Chunk.array(json.getBytes(UTF_8))))
    val request = CachedTest.httpRequestOf(Fixtures.mkJrpcRequest(key.method, 99))
    val limited = for
      pg    <- fresh
      limit <- Resource.eval(StoreBackpressure.make(Some(StoreBackpressureDesc(1))))
      store <- Postgresql.resource("db", pg.copy(maxConns = 1), backpressure = limit)
      _     <- Resource.eval(eventually(store.healthCheck.get)(identity))
    yield store
    limited.use { store =>
      Cached.resource(Deny, store, 1.minute, "cache").use { cache =>
        for
          _     <- put(store, key, large)
          _     <- hit(store, key)
          parts <- cache(request)
            .encode(Shape.Single)
            .zipWithIndex
            .evalTap {
              case (_, 0L) =>
                (put(store, key) *> eventually(store.getAll(List(key)))(_.get(key).contains(entry)))
                  .timeout(3.seconds)
                  .void
              case _ => IO.unit
            }
            .map(_._1)
            .compile
            .toList
        yield assertEquals(new String(Chunk.concat(parts).toArray, UTF_8), "{\"id\":99," + json.drop(1))
      }
    }
  }

  test("a response larger than 1 MiB occupies one row with the complete encoded entry") {
    val large = sizedEntry(2 * 1024 * 1024)
    fresh.use { pg =>
      open(pg).use { store =>
        for
          _     <- put(store, key, large)
          found <- hit(store, key)
          _     <- connection.use { c =>
            IO.blocking(Using.resource(c.createStatement()) { s =>
              val rows = s.executeQuery(s"""SELECT value FROM "${pg.table}"""")
              assert(rows.next())
              val value = rows.getBytes(1)
              assert(!rows.next(), "expected one row per cache key")
              assertEquals(Entry.decode(value, large.bodySize.toLong), Some(large))
            })
          }
        yield assertEquals(found, large)
      }
    }
  }

  test("a batch replays one large hit twice with independent IDs") {
    val large  = sizedEntry(1024 * 1024 + 1)
    val suffix = new String(large.response.bytes.drop(1).toArray, UTF_8)
    val ids    = List(99, 123)
    val body   = RequestBody.fromChunk(Chunk.from(ids.map(id => Fixtures.mkJrpcRequest(key.method, id))))
    fresh.flatMap(open).use { store =>
      Cached.resource(Deny, store, 1.minute, "cache").use { cache =>
        for
          _      <- put(store, key, large)
          stored <- hit(store, key)
          parts  <- cache(RPCRequest(WireBody.Built(body))).encode(Shape.Multiple).compile.toList
        yield
          assertEquals(stored, large)
          assertEquals(
            new String(Chunk.concat(parts).toArray, UTF_8),
            ids.map(i => s"""{"id":$i,$suffix""").mkString("[", ",", "]")
          )
      }
    }
  }

  test("a rejected large replacement preserves the previous entry and releases the write slot") {
    fresh.use { pg =>
      val limited = for
        limit <- Resource.eval(StoreBackpressure.make(Some(StoreBackpressureDesc(1))))
        store <- Postgresql.resource("db", pg, backpressure = limit)
        _     <- Resource.eval(eventually(store.healthCheck.get)(identity))
      yield store
      limited.use { store =>
        for
          _ <- put(store, key)
          _ <- hit(store, key)
          _ <- connection.use(c =>
            run(c, s"""ALTER TABLE "${pg.table}" ADD CONSTRAINT small_only CHECK (octet_length(value) < 1024)""")
          )
          _ <- put(store, key, sizedEntry(3 * 1024 * 1024))
          // The single admission slot prevents the read until the background writer finishes.
          saved <- hit(store, key)
        yield assertEquals(saved, entry)
      }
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

  test("numeric parameter spellings share a row without merging distinct values") {
    def params(number: String): Key =
      val json = io.circe.parser.parse(s"""[{"nested":[$number]}]""").fold(e => fail(e.message), identity)
      key.copy(params = Some(json))

    fresh.flatMap(open).use { store =>
      List(
        ("1", "1.0", "1e0", "\"1\""),
        ("9007199254740993", "9007199254740993.0", "90071992547409930e-1", "9007199254740992"),
        ("-0", "-0.0", "-0e0", "0"),
        ("1e9999999999", "10e9999999998", "1.00e9999999999", "1e9999999998")
      ).traverse_ { (original, decimal, exponent, different) =>
        val written = params(original)
        for
          _ <- put(store, written)
          _ <- hit(store, written)
          _ <- List(decimal, exponent, different).traverse_ { spelling =>
            val read = params(spelling)
            store.getAll(List(read)).map { rows =>
              assertEquals(rows.contains(read), read == written, s"$original vs $spelling")
            }
          }
        yield ()
      }
    }
  }

  test("differently named caches share a PostgreSQL entry across pools and replay the caller ID") {
    fresh.use { pg =>
      val upstream                                = AtomicInteger(0)
      def cache(store: StoreStrategy, value: Int) =
        Cached
          .resource(CachedTest.CountingMock(upstream, value), store, 1.minute, s"cache-$value")
          .map(RemoteClient(_))
      def request(client: RemoteClient, id: Int) =
        client.process(CachedTest.httpRequestOf(Fixtures.mkJrpcRequest(key.method, id)))
      val clients = for
        a      <- open(pg)
        b      <- open(pg)
        first  <- cache(a, 42)
        second <- cache(b, 43)
      yield (writer = a, first = first, second = second)
      clients.use { c =>
        for
          _      <- request(c.first, 1)
          _      <- hit(c.writer, key)
          result <- request(c.second, 99)
        yield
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
        put(store, k, sizedEntry(mib * 1024 * 1024)) *> hit(store, k).void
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

  test("a timed out read releases its slot while a write still holds the only connection") {
    fresh.use { pg =>
      val config = pg.copy(maxConns = 1, readTimeout = 200.millis, writeTimeout = 10.seconds)
      StoreBackpressure.make(Some(StoreBackpressureDesc(2))).flatMap { limit =>
        Postgresql.resource("db", config, backpressure = limit).use { store =>
          for
            _ <- eventually(store.healthCheck.get)(identity)
            _ <- lock(pg.table).use { _ =>
              for
                _      <- put(store, key)
                _      <- eventually(waiting(pg.table, "INSERT"))(identity)
                result <- store.getAll(List(key)).attempt
                _ = assert(result.left.exists(_.getMessage == "TimeoutException"))
                _       <- eventually(limit.permit.use(IO.pure))(identity).timeout(1.second)
                blocked <- waiting(pg.table, "INSERT")
              yield assert(blocked)
            }
            found <- hit(store, key)
          yield assertEquals(found, entry)
        }
      }
    }
  }

  test("a timed out lookup falls back upstream, cancels the statement and frees the connection") {
    fresh.use { pg =>
      open(pg.copy(readTimeout = 400.millis, maxConns = 1)).use { store =>
        val request = CachedTest.httpRequestOf(Fixtures.mkJrpcRequest(key.method, 5))
        Cached.resource(CachedTest.CountingMock(AtomicInteger(0), 42), store, 1.minute, "cache").use { cache =>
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

  test("a lookup timeout between probes sends every ID upstream") {
    fresh.use { pg =>
      open(pg.copy(readTimeout = 300.millis)).use { store =>
        val calls    = AtomicInteger(0)
        val fallback = CachedTest.CountingMock(calls, 42)
        val ids      = List(5, 6)
        val body     = RequestBody.fromChunk(Chunk.from(ids.map(id => Fixtures.mkJrpcRequest(key.method, id))))
        (lock(pg.table), Cached.resource(fallback, store, 1.minute, "cache")).tupled.use { (_, cache) =>
          for
            healthy <- store.healthCheck.get
            result  <- RemoteClient(cache).process(RPCRequest(WireBody.Built(body)))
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

  test("a delayed INSERT cannot extend the original expiry") {
    fresh.use { pg =>
      open(pg).use { store =>
        for
          start <- lock(pg.table).use { unlock =>
            for
              start <- IO.realTimeInstant
              _     <- put(store, key, ttl = 5.seconds)
              _     <- eventually(waiting(pg.table, "INSERT"))(identity)
              _     <- IO.sleep(400.millis) *> unlock
            yield start
          }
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

  test("a failed write preparation returns the error and releases its slot") {
    val limited = for
      pg    <- fresh
      limit <- Resource.eval(StoreBackpressure.make(Some(StoreBackpressureDesc(1))))
      store <- Postgresql.resource("db", pg, backpressure = limit)
      _     <- Resource.eval(eventually(store.healthCheck.get)(identity))
    yield store
    limited.use { store =>
      val failure = new IllegalStateException("failed to prepare response")
      for
        result <- store.put(key, throw failure).attempt.timeout(2.seconds)
        _ = assert(result.left.exists(_ eq failure))
        _     <- put(store, key)
        found <- hit(store, key)
      yield assertEquals(found, entry)
    }
  }

  test("a queued write and an active write hold both slots until SQL finishes") {
    val second  = key.copy(method = "second")
    val third   = key.copy(method = "third")
    val limited = for
      pg    <- fresh
      limit <- Resource.eval(StoreBackpressure.make(Some(StoreBackpressureDesc(2))))
      store <- Postgresql.resource("db", pg.copy(maxConns = 1, writeTimeout = 10.seconds), backpressure = limit)
      _     <- Resource.eval(eventually(store.healthCheck.get)(identity))
    yield (pg, store)
    limited.use { (pg, store) =>
      for
        _ <- lock(pg.table).use { _ =>
          for
            _       <- put(store, key)
            _       <- eventually(waiting(pg.table, "INSERT"))(identity)
            _       <- put(store, second)
            _       <- store.put(third, fail("a saturated store must not evaluate the payload"))
            skipped <- store.getAll(List(key, second)).timeout(1.second)
          yield assert(skipped.isEmpty)
        }
        _ <- hit(store, key)
        _ <- hit(store, second)
        _ <- put(store, third)
        _ <- hit(store, third)
      yield ()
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
              val large  = sizedEntry(33 * 1024 * 1024)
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
                assertEquals(found.bodySize, large.bodySize)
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
        val larger = Entry(sizedEntry(100).response.copy(upstream = None))
        for
          _       <- put(writer, key)
          _       <- hit(reader, key)
          _       <- put(writer, key, larger)
          updated <- eventually(writer.getAll(List(key)))(_.get(key).exists(_.bodySize == 100))
          skipped <- reader.getAll(List(key))
        yield
          assertEquals(updated(key).response.upstream, None)
          assertEquals(skipped.size, 0)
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
              s"""INSERT INTO "${pg.table}" (key, value, expires_at)
          SELECT i::text, 'expired'::bytea, now() FROM generate_series(1, 10001) AS i"""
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

  test("an unavailable PostgreSQL store reports skipped reads and writes without evaluating the payload") {
    MetricsProbe
      .collect { meter =>
        Postgresql.resource("db", config("absent"), meter = meter).use { store =>
          for
            read <- store.getAll(List(key)).attempt
            _    <- store.put(key, fail("unhealthy store evaluated the payload"))
          yield assert(read.isLeft)
        }
      }
      .map { metrics =>
        val points = MetricsProbe.counterPoints(metrics, "lobster_store_operation_number")
        assertEquals(
          points.map(p => (p.attributes("operation"), p.attributes("outcome"), p.attributes("reason"))).toSet,
          Set(("get", "skipped", "unhealthy"), ("set", "skipped", "unhealthy"))
        )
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
