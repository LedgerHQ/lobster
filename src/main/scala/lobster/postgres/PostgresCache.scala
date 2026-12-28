// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.postgres

import _root_.scribe.cats.io.*
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Semaphore
import cats.effect.std.Supervisor
import cats.syntax.foldable.*
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import fs2.Chunk
import io.circe.Json
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.sql.Types
import java.time.OffsetDateTime
import java.util.HexFormat
import lobster.cache.ResponseCache
import lobster.cache.ResponseCache.Entry
import lobster.cache.ResponseCache.Key
import lobster.desc.StoreDesc
import org.postgresql.ds.PGSimpleDataSource
import scala.concurrent.duration.*
import scala.util.Using

/**
 * Responses in a Postgres table that several Lobster instances share.
 *
 * The database never slows a request more than `getTimeout`, and never fails one. Writes run in the background.
 * After a failure, the store is offline: reads are misses and writes are dropped, until a background check
 * finds the table again. This also covers a database that is not there yet when Lobster starts.
 */
final class PostgresCache private (
    id: String,
    desc: StoreDesc.Postgresql,
    pool: HikariDataSource,
    background: Supervisor[IO],
    connections: Semaphore[IO],
    writes: Semaphore[IO],
    pendingBytes: Ref[IO, Long],
    online: Ref[IO, Boolean]
) extends ResponseCache:

  import PostgresCache.*

  // Quoted: a table can have the name of an SQL keyword.
  private val table = s"\"${desc.table}\""

  val maxBytes: Long = MaxPendingBytes

  /**
   * Bytes held by the writes that did not end yet.
   */
  private[postgres] def pending: IO[Long] = pendingBytes.get

  def getAll(keys: List[Key]): IO[Map[Key, Entry]] =
    online.get.flatMap {
      case false => IO.pure(Map.empty)
      case true  =>
        IO.delay(keys.map(key => RowId.of(desc.network, key) -> key).toMap)
          .flatMap(byRow => query(desc.getTimeout)(select(_, byRow)))
          .handleErrorWith(err => goOffline(err).as(Map.empty))
    }

  def put(
      key: Key,
      bytes: Array[Byte],
      bounds: (Int, Int),
      ttl: FiniteDuration,
      metadata: Option[Chunk[Byte]]
  ): IO[Unit] =
    online.get.flatMap(
      IO.whenA(_)(
        // The queue keeps the row id and not `key`, whose params can be larger than the response.
        IO.delay((RowId.of(desc.network, key), ttl.fromNow))
          .flatMap((row, expiry) =>
            val size = bytes.length.toLong + metadata.fold(0)(_.size) + row.partition.length + row.range.length
            enqueue(size) { connection =>
              val left = expiry.timeLeft // the time spent in the queue counts
              if left > Duration.Zero then upsert(connection, row, bytes, bounds, left, metadata)
            }
          )
      )
    )

  // The bytes count as pending until the thread that holds them ends, which can be after the timeout.
  private def enqueue(size: Long)(run: Connection => Unit): IO[Unit] =
    val reserve = pendingBytes.modify(pending =>
      if pending + size > MaxPendingBytes then (pending, false) else (pending + size, true)
    )
    val write = online.get
      .flatMap(IO.whenA(_)(withConnection(run)))
      .guarantee(pendingBytes.update(_ - size))
      .timeoutAndForget(desc.setTimeout)
      .handleErrorWith(goOffline)
    IO.uncancelable(_ => reserve.flatMap(IO.whenA(_)(background.supervise(writes.permit.surround(write)).void)))

  def cleanUp: IO[Unit] =
    deleteAll("expires_at <= now()") *>
      desc.maxBytes.traverse_(max =>
        query(MaintenanceTimeout)(oldestToKeep(_, max)).flatMap(_.traverse_(t => deleteAll("created_at < ?", t)))
      )

  private def deleteAll(condition: String, args: OffsetDateTime*): IO[Unit] =
    query(MaintenanceTimeout)(deleteBatch(_, condition, args))
      .flatMap(deleted => IO.whenA(deleted == CleanUpBatch)(deleteAll(condition, args*)))

  // JDBC blocks its thread and cannot be interrupted. On a timeout, the caller goes on at once, and the thread ends
  // later, with the statement or socket timeout. The semaphore keeps the number of blocked threads low.
  private def query[A](limit: FiniteDuration)(run: Connection => A): IO[A] =
    withConnection(run).timeoutAndForget(limit)

  private def withConnection[A](run: Connection => A): IO[A] =
    connections.permit.surround(IO.blocking(Using.resource(pool.getConnection)(run)))

  // Once the responses reach `MaxReadBytes`, the next ones are misses. The first one always fits, whatever its size.
  // `octet_length` does not read the large values: Postgres keeps their size in the row.
  private def select(connection: Connection, byRow: Map[RowId, Key]): Map[Key, Entry] =
    val (partitions, ranges) = byRow.keys.toArray.map(row => (row.partition, row.range)).unzip
    Using.resource(
      prepare(
        connection,
        desc.getTimeout,
        s"""SELECT partition_key, range_key, value, id_from, id_to, metadata FROM (
           |  SELECT cached.*, sum(octet_length(value) + coalesce(octet_length(metadata), 0))
           |    OVER (ORDER BY n ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS bytes_before
           |  FROM $table AS cached
           |  JOIN unnest(?, ?) WITH ORDINALITY AS wanted(p, r, n) ON partition_key = p AND range_key = r
           |  WHERE expires_at > now()
           |) AS found WHERE coalesce(bytes_before, 0) < $MaxReadBytes""".stripMargin
      )
    ) { statement =>
      statement.setArray(1, connection.createArrayOf("text", partitions.map(identity[AnyRef])))
      statement.setArray(2, connection.createArrayOf("text", ranges.map(identity[AnyRef])))
      Using.resource(statement.executeQuery()) { rows =>
        Iterator
          .continually(rows)
          .takeWhile(_.next())
          .map(row => byRow(RowId(row.getString(1), row.getString(2))) -> entryOf(row))
          .toMap
      }
    }

  private def entryOf(row: ResultSet): Entry =
    Entry(row.getBytes(3), (row.getInt(4), row.getInt(5)), Option(row.getBytes(6)).map(Chunk.array(_)))

  // The database clock sets the expiry, so instances with different clocks agree.
  private def upsert(
      connection: Connection,
      row: RowId,
      bytes: Array[Byte],
      bounds: (Int, Int),
      ttl: FiniteDuration,
      metadata: Option[Chunk[Byte]]
  ): Unit =
    Using.resource(
      prepare(
        connection,
        desc.setTimeout,
        s"""INSERT INTO $table (partition_key, range_key, value, id_from, id_to, metadata, created_at, expires_at)
           |VALUES (?, ?, ?, ?, ?, ?, now(), now() + make_interval(secs => ?))
           |ON CONFLICT (partition_key, range_key) DO UPDATE SET
           |  value = EXCLUDED.value, id_from = EXCLUDED.id_from, id_to = EXCLUDED.id_to,
           |  metadata = EXCLUDED.metadata, created_at = EXCLUDED.created_at, expires_at = EXCLUDED.expires_at""".stripMargin
      )
    ) { statement =>
      statement.setString(1, row.partition)
      statement.setString(2, row.range)
      statement.setBytes(3, bytes)
      statement.setInt(4, bounds._1)
      statement.setInt(5, bounds._2)
      metadata.fold(statement.setNull(6, Types.BINARY))(chunk => statement.setBytes(6, chunk.toArray))
      statement.setDouble(7, ttl.toMicros / 1e6)
      val _ = statement.executeUpdate()
    }

  // SKIP LOCKED: instances that clean at the same time share the work.
  private def deleteBatch(connection: Connection, condition: String, args: Seq[OffsetDateTime]): Int =
    Using.resource(
      prepare(
        connection,
        MaintenanceTimeout,
        s"""DELETE FROM $table WHERE ctid = ANY(ARRAY(
           |  SELECT ctid FROM $table WHERE $condition LIMIT $CleanUpBatch FOR UPDATE SKIP LOCKED
           |))""".stripMargin
      )
    ) { statement =>
      args.zipWithIndex.foreach((arg, i) => statement.setObject(i + 1, arg))
      statement.executeUpdate()
    }

  // Adds up the sizes from the newest response to the oldest, second by second, until the total is over `max`.
  // `pg_column_size` does not read the large values: Postgres keeps their size in the row.
  private def oldestToKeep(connection: Connection, max: Long): Option[OffsetDateTime] =
    Using.resource(
      prepare(
        connection,
        MaintenanceTimeout,
        s"""SELECT max(second) + interval '1 second' FROM (
           |  SELECT second, sum(bytes) OVER (ORDER BY second DESC) AS total FROM (
           |    SELECT date_trunc('second', created_at) AS second,
           |      sum(pg_column_size(value) + coalesce(pg_column_size(metadata), 0)
           |        + pg_column_size(partition_key) + pg_column_size(range_key)) AS bytes
           |    FROM $table GROUP BY 1
           |  ) AS seconds
           |) AS totals WHERE total > ?""".stripMargin
      )
    ) { statement =>
      statement.setLong(1, max)
      Using.resource(statement.executeQuery()) { rows =>
        val _ = rows.next()
        Option(rows.getObject(1, classOf[OffsetDateTime]))
      }
    }

  // UNLOGGED: a cache can be lost in a crash, so it does not need the WAL. The statements run in one transaction,
  // and the lock makes instances that start together create the table one after the other.
  private def createSchema(connection: Connection): Unit =
    Using.resource(connection.createStatement()) { statement =>
      val _ = statement.execute(
        s"""SELECT pg_advisory_xact_lock(hashtext('${desc.table}'));
           |CREATE UNLOGGED TABLE IF NOT EXISTS $table (
           |  partition_key TEXT NOT NULL,
           |  range_key     TEXT NOT NULL,
           |  value         BYTEA NOT NULL,
           |  id_from       INT NOT NULL,
           |  id_to         INT NOT NULL,
           |  metadata      BYTEA,
           |  created_at    TIMESTAMPTZ NOT NULL,
           |  expires_at    TIMESTAMPTZ NOT NULL,
           |  PRIMARY KEY (partition_key, range_key)
           |);
           |CREATE INDEX IF NOT EXISTS "${desc.table}_expires_at_idx" ON $table (expires_at)
           |""".stripMargin
      )
    }

  private def checkTable(connection: Connection): Unit =
    Using.resource(connection.createStatement()) { statement =>
      val _ = statement.execute(
        s"SELECT partition_key, range_key, value, id_from, id_to, metadata, created_at, expires_at FROM $table LIMIT 0"
      )
    }

  // Uncancelable: a request canceled between the two steps would leave the store offline forever.
  private def goOffline(err: Throwable): IO[Unit] =
    IO.uncancelable(_ =>
      online.getAndSet(false).flatMap {
        case false => IO.unit
        case true  =>
          background.supervise(IO.sleep(MinRetryDelay) *> goOnline(MinRetryDelay)) *>
            warn(s"[cache $id] offline: ${describe(err)}")
      }
    )

  private def goOnline(retryDelay: FiniteDuration): IO[Unit] =
    val check = query(desc.initTimeout)(checkTable)
    val setUp = check.recoverWith {
      case err: SQLException if err.getSQLState == UndefinedTable && !desc.skipSchemaSetup =>
        query(desc.initTimeout)(createSchema) *> check
    }
    setUp.attempt.flatMap {
      case Right(_)  => online.set(true) *> info(s"[cache $id] online")
      case Left(err) =>
        warn(s"[cache $id] still offline: ${describe(err)}") *>
          IO.sleep(retryDelay) *> goOnline((retryDelay * 2).min(MaxRetryDelay))
    }

  private val cleanUpLoop: IO[Unit] =
    (IO.sleep(CleanUpInterval) *> online.get.flatMap(IO.whenA(_)(cleanUp.handleErrorWith(goOffline)))).foreverM

object PostgresCache:

  // Responses that wait for a write stay in memory: over this budget, new ones are dropped.
  private val MaxPendingBytes    = 64L * 1024L * 1024L
  private val MaxReadBytes       = 16L * 1024L * 1024L
  private val MinRetryDelay      = 1.second
  private val MaxRetryDelay      = 10.seconds
  private val CleanUpInterval    = 5.minutes
  private val CleanUpBatch       = 10_000
  private val MaintenanceTimeout = 30.seconds
  private val UndefinedTable     = "42P01"

  /**
   * Returns at once. The connection opens in the background, and the cache is empty until then.
   */
  def resource(id: String, desc: StoreDesc.Postgresql): Resource[IO, PostgresCache] =
    for
      pool        <- Resource.make(IO.blocking(openPool(id, desc)))(pool => IO.blocking(pool.close()))
      background  <- Supervisor[IO](await = false)
      connections <- Resource.eval(Semaphore[IO](desc.maxConns.toLong))
      // Half of the connections at most, so that writes cannot block all the reads.
      writes  <- Resource.eval(Semaphore[IO]((desc.maxConns / 2).max(1).toLong))
      pending <- Resource.eval(IO.ref(0L))
      online  <- Resource.eval(IO.ref(false))
      cache = PostgresCache(id, desc, pool, background, connections, writes, pending, online)
      _ <- Resource.eval(background.supervise(cache.goOnline(MinRetryDelay)))
      _ <- Resource.eval(IO.unlessA(desc.skipSchemaSetup)(background.supervise(cache.cleanUpLoop).void))
    yield cache

  private def openPool(id: String, desc: StoreDesc.Postgresql): HikariDataSource =
    val source = PGSimpleDataSource()
    source.setApplicationName("lobster")
    source.setTcpKeepAlive(true)
    source.setConnectTimeout(ceilSeconds(desc.initTimeout))
    source.setSocketTimeout(ceilSeconds(MaintenanceTimeout))
    source.setURL(desc.connectionUri.jdbcUrl) // after the defaults: the parameters of the URI win
    desc.connectionUri.user.foreach(source.setUser)
    desc.connectionUri.password.orElse(sys.env.get("PGPASSWORD")).foreach(source.setPassword)

    val config = HikariConfig()
    config.setDataSource(source)
    config.setPoolName(s"cache-$id")
    config.setMinimumIdle(desc.minConns)
    config.setMaximumPoolSize(desc.maxConns)
    config.setConnectionTimeout(desc.initTimeout.toMillis.max(250L)) // 250 ms is the minimum of HikariCP
    config.setInitializationFailTimeout(-1L)                         // start without the database
    HikariDataSource(config)

  private def prepare(connection: Connection, limit: FiniteDuration, sql: String): PreparedStatement =
    val statement = connection.prepareStatement(sql)
    statement.setQueryTimeout(ceilSeconds(limit))
    statement

  private def ceilSeconds(duration: FiniteDuration): Int = (duration.toMillis / 1000.0).ceil.toInt.max(1)

  private def describe(err: Throwable): String =
    val cause = Option(err.getCause).filter(_ ne err).fold("")(c => s" (${c.getMessage})")
    s"${err.getClass.getSimpleName}: ${err.getMessage}$cause"

  /**
   * Primary key of a cached response. The client controls the method and the params, so they only appear as a
   * hash, except for a method name that is safe to show.
   */
  final case class RowId(partition: String, range: String)

  object RowId:
    private val readableMethod = "[A-Za-z0-9_.-]{1,64}".r

    def of(network: String, key: Key): RowId =
      val identity = Json.obj(
        "network"  -> Json.fromString(network),
        "cache"    -> Json.fromString(key.cacheName),
        "method"   -> Json.fromString(key.method),
        "params"   -> key.params.fold(Json.arr())(Json.arr(_)), // no params and `null` are different calls
        "metadata" -> Json.fromFields(key.metadata.view.mapValues(Json.fromString))
      )
      val hash   = MessageDigest.getInstance("SHA-256").digest(identity.noSpacesSortKeys.getBytes(UTF_8))
      val method = if readableMethod.matches(key.method) then key.method else "other"
      RowId(s"$network:${key.cacheName}", s"$method:${HexFormat.of().formatHex(hash)}")
