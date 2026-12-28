// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package postgres

import _root_.scribe.cats.io.*
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Semaphore
import cats.syntax.foldable.*
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import io.circe.Printer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.sql.Types
import java.time.OffsetDateTime
import java.util.HexFormat
import lobster.cache.ResponseCache.Entry
import lobster.desc.RemoteDesc
import org.postgresql.ds.PGSimpleDataSource
import scala.concurrent.duration.*
import scala.util.Using

/**
 * Answers from a Postgres table that several Lobster instances share, and keeps in it the responses that a
 * `Cache` sends (see [[StoreCall]]). A call without a stored response gets an empty result.
 *
 * The health check creates the table. While it fails, every call gets an error at once.
 */
final class PostgresRemote private (
    desc: RemoteDesc.Postgresql,
    database: Database,
    writes: Semaphore[IO],
    pendingBytes: Ref[IO, Long],
    lastWarning: Ref[IO, Option[FiniteDuration]],
    override val healthCheck: Check
) extends Remote:

  import PostgresRemote.*
  import database.*

  def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    val answer = req.store.flatMap(_.keep).fold(read(req))(write(req, _))
    Stream
      .eval(ifHealthy(answer).handleErrorWith {
        case Unhealthy     => IO.pure(failure(req, Unhealthy.getMessage))
        case TooManyWrites => warnSometimes(TooManyWrites).as(refusal(req))
        case err           => warnSometimes(err).as(failure(req, describe(err)))
      })
      .flatMap(Stream.emits)

  private def ifHealthy[A](run: IO[A]): IO[A] =
    healthCheck.get.ifM(run, IO.raiseError(Unhealthy))

  private def read(req: RPCRequest): IO[List[ResponseFrame]] =
    for
      calls   <- IO.delay(req.body.toList.map(call => call -> keyOf(desc.network, req, call)))
      entries <- query(sql.select, desc.getTimeout)(select(_, calls.map(_._2).distinct))
        .timeoutAndForget(desc.getTimeout)
    yield
      val (misses, hits) = calls.partitionMap((call, key) => entries.get(key).map(call -> _).toRight(call))
      hits.flatMap((call, entry) => ResponseFrame.withId(entry.bytes, entry.bounds, call.id, entry.metadata).toList) ++
        misses.map(call => ResponseFrame.emptyResponse(call.id))

  // A write counts as pending until its thread ends: JDBC cannot be interrupted.
  private def write(req: RPCRequest, response: StoredResponse): IO[List[ResponseFrame]] =
    val key     = keyOf(desc.network, req, req.body.values.head)
    val entry   = response.entry
    val size    = entry.bytes.length.toLong + entry.metadata.fold(0)(_.size)
    val reserve = pendingBytes.modify(pending =>
      if pending + size > MaxPendingBytes then (pending, false) else (pending + size, true)
    )
    val insert = query(sql.upsert, desc.setTimeout) { statement =>
      val ttl = response.expiry.timeLeft // the time spent in the queue counts
      if ttl > Duration.Zero then upsert(statement, key, entry, ttl)
    }
    IO.uncancelable(poll =>
      reserve.flatMap {
        case false => IO.raiseError(TooManyWrites)
        case true  => poll(writes.permit.surround(ifHealthy(insert))).guarantee(pendingBytes.update(_ - size)).as(Nil)
      }
    )

  /**
   * Bytes of the writes that did not end yet.
   */
  private[postgres] def pending: IO[Long] = pendingBytes.get

  private[postgres] def cleanUp: IO[Unit] = database.cleanUp

  // One line at most every 10 seconds: when the database is slow, every request fails.
  private def warnSometimes(err: Throwable): IO[Unit] =
    IO.monotonic
      .flatMap(now =>
        lastWarning.modify {
          case Some(last) if now - last < WarningInterval => (Some(last), false)
          case _                                          => (Some(now), true)
        }
      )
      .flatMap(IO.whenA(_)(warn(s"[${desc.name}] ${describe(err)}")))

/**
 * The table, and the only access to it, so that every statement has a time limit.
 */
private final class Database(desc: RemoteDesc.Postgresql, pool: HikariDataSource, connections: Semaphore[IO]):

  import PostgresRemote.*

  val sql = Sql(desc.table)

  // JDBC blocks its thread and cannot be interrupted. The semaphore keeps the number of blocked threads low.
  def query[A](text: String, limit: FiniteDuration)(run: PreparedStatement => A): IO[A] =
    connections.permit.surround(
      IO.blocking(
        Using.resource(pool.getConnection)(connection =>
          Using.resource(connection.prepareStatement(text)) { statement =>
            statement.setQueryTimeout(ceilSeconds(limit))
            run(statement)
          }
        )
      )
    )

  /**
   * Fails when the table cannot be read. Creates it when it does not exist.
   */
  def checkTable: IO[Unit] =
    val check = query(sql.check, desc.initTimeout)(_.execute()).void
    check
      .recoverWith {
        case err: SQLException if err.getSQLState == UndefinedTable =>
          // Another instance can create the table at the same time. Then this one fails, but the table is there.
          query(sql.create, desc.initTimeout)(_.execute()).void.handleErrorWith(err => check.adaptError(_ => err))
      }
      .timeoutAndForget(desc.initTimeout)

  /**
   * Deletes the expired rows, then the oldest ones while the table is over `maxBytes`.
   */
  def cleanUp: IO[Unit] =
    deleteAll("expires_at <= now()") *>
      desc.maxBytes.traverse_(max =>
        query(sql.oldestToKeep, MaintenanceTimeout)(oldestToKeep(_, max))
          .flatMap(_.traverse_(oldest => deleteAll("created_at < ?", oldest)))
      )

  private def deleteAll(condition: String, args: OffsetDateTime*): IO[Unit] =
    query(sql.deleteBatch(condition), MaintenanceTimeout) { statement =>
      args.zipWithIndex.foreach((arg, i) => statement.setObject(i + 1, arg))
      statement.executeUpdate()
    }.flatMap(deleted => IO.whenA(deleted == CleanUpBatch)(deleteAll(condition, args*)))

object PostgresRemote:

  // Over this budget, new responses are not kept.
  private val MaxPendingBytes              = 64L * 1024L * 1024L
  private val MaxReadBytes                 = 16L * 1024L * 1024L
  private val HealthCheckPeriod            = 5.seconds
  private val WarningInterval              = 10.seconds
  private val CleanUpInterval              = 5.minutes
  private[postgres] val CleanUpBatch       = 10_000
  private[postgres] val MaintenanceTimeout = 30.seconds
  private[postgres] val UndefinedTable     = "42P01"
  private val FormatVersion                = 1

  private object Unhealthy     extends Exception("the database is not available")
  private object TooManyWrites extends Exception("too many responses wait for the database, new ones are not kept")

  /**
   * Returns at once: the connection opens in the background, and the remote is unhealthy until then.
   */
  def resource(desc: RemoteDesc.Postgresql): Resource[IO, PostgresRemote] =
    for
      pool        <- Resource.make(IO.blocking(openPool(desc)))(pool => IO.blocking(pool.close()))
      connections <- Resource.eval(Semaphore[IO](desc.maxConns.toLong))
      database = Database(desc, pool, connections)
      // Half of the connections at most, so that writes cannot block all the reads.
      writes  <- Resource.eval(Semaphore[IO]((desc.maxConns / 2).max(1).toLong))
      pending <- Resource.eval(IO.ref(0L))
      warning <- Resource.eval(IO.ref(Option.empty[FiniteDuration]))
      check   <- Check.periodic(HealthCheckPeriod)(orWarn(desc, "health check")(database.checkTable))
      cleanUp = check.get.ifM(orWarn(desc, "cleanup")(database.cleanUp).void, IO.unit)
      _ <- (IO.sleep(CleanUpInterval) *> cleanUp).foreverM.background
    yield PostgresRemote(desc, database, writes, pending, warning, check)

  private def orWarn(desc: RemoteDesc.Postgresql, task: String)(run: IO[Unit]): IO[Boolean] =
    run.as(true).handleErrorWith(err => warn(s"[${desc.name}] $task failed: ${describe(err)}").as(false))

  private def openPool(desc: RemoteDesc.Postgresql): HikariDataSource =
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
    config.setPoolName(desc.name)
    config.setMinimumIdle(desc.minConns)
    config.setMaximumPoolSize(desc.maxConns)
    config.setConnectionTimeout(desc.initTimeout.toMillis.max(250L)) // 250 ms is the minimum of HikariCP
    config.setInitializationFailTimeout(-1L)                         // start without the database
    HikariDataSource(config)

  private def failure(req: RPCRequest, message: String): List[ResponseFrame] =
    req.body.toList.map(call =>
      ResponseFrame.transportErrorResponse(call.id, JrpcErrors.internalError("Database error"), message)
    )

  // Not a failure of the database: `OutlierDetection` must not count it.
  private def refusal(req: RPCRequest): List[ResponseFrame] =
    req.body.toList.map(call =>
      ResponseFrame.lobsterErrorResponse(call.id, JrpcErrors.internalError(TooManyWrites.getMessage))
    )

  private[postgres] def ceilSeconds(duration: FiniteDuration): Int = (duration.toMillis / 1000.0).ceil.toInt.max(1)

  private def describe(err: Throwable): String =
    val cause = Option(err.getCause).filter(_ ne err).fold("")(c => s" (${c.getMessage})")
    s"${err.getClass.getSimpleName}: ${err.getMessage}$cause"

  // Non-ASCII characters are escaped, so that two different texts never give the same bytes.
  private val printer = Printer.noSpaces.copy(sortKeys = true, escapeNonAscii = true)

  private val readableMethod = "[A-Za-z0-9_.-]{1,64}".r

  /**
   * The client controls the method and the params, so they only appear as a hash, except for a method name that is
   * safe to show. The start of the key is only there to read the table.
   */
  private[postgres] def keyOf(network: String, req: RPCRequest, call: WireRequest): String =
    val cache    = req.store.fold("")(_.cacheName)
    val identity = Json.obj(
      "version"  -> Json.fromInt(FormatVersion),
      "network"  -> Json.fromString(network),
      "cache"    -> Json.fromString(cache),
      "method"   -> Json.fromString(call.method.value),
      "params"   -> call.params.fold(Json.arr())(Json.arr(_)), // no params and `null` are different calls
      "metadata" -> Json.fromFields(req.metadata.view.mapValues(Json.fromString))
    )
    val hash   = MessageDigest.getInstance("SHA-256").digest(printer.print(identity).getBytes(UTF_8))
    val method = if readableMethod.matches(call.method.value) then call.method.value else "other"
    s"$network:$cache:$method:${HexFormat.of().formatHex(hash)}"

  private def select(statement: PreparedStatement, keys: List[String]): Map[String, Entry] =
    statement.setArray(1, statement.getConnection.createArrayOf("text", keys.toArray[AnyRef]))
    Using.resource(statement.executeQuery()) { rows =>
      Iterator.continually(rows).takeWhile(_.next()).map(row => row.getString(1) -> entryOf(row)).toMap
    }

  private def entryOf(row: ResultSet): Entry =
    Entry(row.getBytes(2), (row.getInt(3), row.getInt(4)), Option(row.getBytes(5)).map(Chunk.array(_)))

  private def upsert(statement: PreparedStatement, key: String, entry: Entry, ttl: FiniteDuration): Unit =
    statement.setString(1, key)
    statement.setBytes(2, entry.bytes)
    statement.setInt(3, entry.bounds._1)
    statement.setInt(4, entry.bounds._2)
    entry.metadata.fold(statement.setNull(5, Types.BINARY))(chunk => statement.setBytes(5, chunk.toArray))
    statement.setDouble(6, ttl.toMicros / 1e6)
    val _ = statement.executeUpdate()

  private[postgres] def oldestToKeep(statement: PreparedStatement, max: Long): Option[OffsetDateTime] =
    statement.setLong(1, max)
    Using.resource(statement.executeQuery()) { rows =>
      val _ = rows.next()
      Option(rows.getObject(1, classOf[OffsetDateTime]))
    }

  private[postgres] final class Sql(name: String):
    // Quoted: a table can have the name of an SQL keyword.
    private val table = s"\"$name\""

    val check: String = s"SELECT key, value, id_from, id_to, metadata, created_at, expires_at FROM $table LIMIT 0"

    // UNLOGGED: a cache can be lost in a crash, so it does not need the WAL.
    val create: String =
      s"""CREATE UNLOGGED TABLE IF NOT EXISTS $table (
         |  key        TEXT PRIMARY KEY,
         |  value      BYTEA NOT NULL,
         |  id_from    INT NOT NULL,
         |  id_to      INT NOT NULL,
         |  metadata   BYTEA,
         |  created_at TIMESTAMPTZ NOT NULL,
         |  expires_at TIMESTAMPTZ NOT NULL
         |);
         |CREATE INDEX IF NOT EXISTS "${name}_expires_at_idx" ON $table (expires_at)""".stripMargin

    // The responses that do not fit in `MaxReadBytes` are misses. The first one is always found, whatever its size.
    // `octet_length` does not read the large values: Postgres keeps their size in the row.
    val select: String =
      s"""SELECT key, value, id_from, id_to, metadata FROM (
         |  SELECT kept.*, row_number() OVER (ORDER BY n) AS position,
         |    sum(octet_length(value) + coalesce(octet_length(metadata), 0)) OVER (ORDER BY n) AS total
         |  FROM $table AS kept JOIN unnest(?) WITH ORDINALITY AS wanted(k, n) ON key = k
         |  WHERE expires_at > clock_timestamp()
         |) AS found WHERE position = 1 OR total <= $MaxReadBytes""".stripMargin

    // The database clock sets the expiry, so instances with different clocks agree.
    val upsert: String =
      s"""INSERT INTO $table (key, value, id_from, id_to, metadata, created_at, expires_at)
         |VALUES (?, ?, ?, ?, ?, now(), now() + make_interval(secs => ?))
         |ON CONFLICT (key) DO UPDATE SET
         |  value = EXCLUDED.value, id_from = EXCLUDED.id_from, id_to = EXCLUDED.id_to,
         |  metadata = EXCLUDED.metadata, created_at = EXCLUDED.created_at, expires_at = EXCLUDED.expires_at""".stripMargin

    // SKIP LOCKED: instances that clean at the same time share the work.
    def deleteBatch(condition: String): String =
      s"""DELETE FROM $table WHERE ctid = ANY(ARRAY(
         |  SELECT ctid FROM $table WHERE $condition LIMIT $CleanUpBatch FOR UPDATE SKIP LOCKED
         |))""".stripMargin

    // Adds up the sizes from the newest response to the oldest, second by second, until the total is over the limit.
    val oldestToKeep: String =
      s"""SELECT max(second) + interval '1 second' FROM (
         |  SELECT second, sum(bytes) OVER (ORDER BY second DESC) AS total FROM (
         |    SELECT date_trunc('second', created_at) AS second,
         |      sum(pg_column_size(value) + coalesce(pg_column_size(metadata), 0) + pg_column_size(key)) AS bytes
         |    FROM $table GROUP BY 1
         |  ) AS seconds
         |) AS totals WHERE total > ?""".stripMargin
