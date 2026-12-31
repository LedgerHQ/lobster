// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import _root_.scribe.cats.io.*
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Semaphore
import cats.effect.std.Supervisor
import cats.syntax.all.*
import com.zaxxer.hikari.HikariConfig
import fs2.Chunk
import io.circe.Json
import io.circe.JsonNumber
import io.circe.Printer
import io.circe.numbers.BiggerDecimal
import java.io.IOException
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.sql.SQLException
import java.time.Instant
import java.util.HexFormat
import java.util.concurrent.TimeoutException
import lobster.desc.StoreStrategyDesc
import lobster.remotes.PostgresqlPages.Row
import lobster.remotes.PostgresqlPages.Write
import lobster.remotes.Store.Entry
import lobster.remotes.Store.Key
import lobster.remotes.StoreInstruments.Result
import org.postgresql.core.Utils.escapeIdentifier
import org.typelevel.doobie.FC
import org.typelevel.doobie.Fragment
import org.typelevel.doobie.Transactor
import org.typelevel.doobie.hikari.HikariTransactor
import org.typelevel.doobie.implicits.*
import org.typelevel.doobie.postgres.implicits.*
import org.typelevel.doobie.util.transactor.Strategy
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

/**
 * Each instance owns a connection pool. Several instances can share the same table.
 */
final class Postgresql private (
    name: String,
    desc: StoreStrategyDesc.Postgresql,
    table: Postgresql.Table,
    val healthCheck: Check,
    supervisor: Supervisor[IO],
    budget: Semaphore[IO],
    writers: Semaphore[IO],
    lastWarning: Ref[IO, Option[FiniteDuration]],
    metrics: StoreInstruments,
    backpressure: StoreBackpressure,
    pageBytes: Int
) extends StoreStrategy:
  import Postgresql.*

  def getAll(keys: List[Key]): IO[Map[Key, Store.Hit]] =
    if keys.isEmpty then IO.pure(Map.empty)
    else
      IO.defer {
        metrics
          .read(keys) {
            healthCheck.get.ifM(
              backpressure
                .read(IO.defer {
                  val indexed = keys.map(k => rowKey(desc.network, name, k) -> k)
                  val lookup  = indexed.toMap
                  table.select(indexed.map(_._1), readPage).map(_.map((id, entry) => lookup(id) -> entry))
                })
                .timeoutAndForget(desc.readTimeout),
              IO.raiseError(Unavailable)
            )
          }
          .adaptError {
            case Unavailable => Unavailable
            case error       => new RuntimeException(describe(error))
          }
      }

  private def readPage(key: String, size: Int): IO[Chunk[Byte]] =
    backpressure.continuation
      .use(_ => table.page(key, size))
      .timeoutAndForget(desc.readTimeout)
      .adaptError { case error => new IOException(s"PostgreSQL cache page unavailable: ${describe(error)}") }

  def put(key: Key, response: => StoredResponse): IO[Unit] =
    metrics.startWrite(key.method).flatMap { write =>
      healthCheck.get.ifM(
        Deferred[IO, Either[Throwable, Unit]].flatMap { admitted =>
          // The writer owns both reservations. The caller waits for admission, never for SQL.
          val task = prepare(key, response)
            .use {
              case Left(skipped) => write(IO.pure(skipped))
              case Right(run)    => admitted.complete(Right(())) *> write(run).handleErrorWith(warnSometimes)
            }
            .attempt
            .flatMap(admitted.complete)
            .void
            .onCancel(admitted.complete(Left(Unavailable)).void)
          supervisor.supervise(task) *> admitted.get.rethrow
        },
        write(IO.pure(Unhealthy))
      )
    }

  private def prepare(key: Key, response: => StoredResponse): Resource[IO, Either[Result, IO[Result]]] =
    backpressure.permit.flatMap {
      case false => Resource.pure(Left(StoreBackpressure.saturated))
      case true  =>
        val stored = response
        if stored.expiry.isOverdue() then Resource.pure(Left(Expired))
        else
          val deadline = desc.writeTimeout.fromNow
          val expiry   = stored.expiry
          stored.entry.flatMap(entry => entry.encode.map(bytes => (bodySize = entry.bodySize, encoded = bytes))) match
            case None                      => Resource.pure(Left(Result.Skipped("invalid")))
            case Some((bodySize, encoded)) =>
              val id     = rowKey(desc.network, name, key)
              val weight = (encoded.size.toLong + 2L * id.length + PostgresqlPages.overhead(bodySize, pageBytes))
                .max(MinWriteBytes)
              Resource.make(budget.tryAcquireN(weight))(reserved => IO.whenA(reserved)(budget.releaseN(weight))).map {
                case false => Left(Result.Skipped("capacity"))
                // Own only the admitted bytes while waiting for a writer, even for a slice of a batch.
                case true =>
                  Right(
                    IO.delay(PostgresqlPages.split(id, encoded, bodySize, pageBytes))
                      .flatMap(upsert(_, expiry, deadline))
                  )
              }
    }

  // Keep reservations until JDBC completes cancellation.
  private def upsert(row: Write, expiry: Deadline, deadline: Deadline): IO[Result] = IO.defer {
    val remaining = deadline.timeLeft
    if remaining <= Duration.Zero then IO.pure(Timeout)
    else writers.permit.use(_ => table.upsert(row, expiry, deadline)).timeout(remaining)
  }

  private[remotes] def cleanUp: IO[Unit] = table.deleteExpired.timeout(30.seconds)

  private def warnSometimes(error: Throwable): IO[Unit] =
    IO.monotonic
      .flatMap { now =>
        lastWarning.modify {
          case last @ Some(time) if now - time < 10.seconds => (last, false)
          case _                                            => (Some(now), true)
        }
      }
      .flatMap(IO.whenA(_)(warn(s"[$name] PostgreSQL write failed: ${describe(error)}")))

object Postgresql:
  private case object Unavailable
      extends IllegalStateException("PostgreSQL store unavailable")
      with scala.util.control.NoStackTrace

  private val Unhealthy = Result.Skipped("unhealthy")
  private val Expired   = Result.Skipped("expired")
  private val Timeout   = Result.Error("timeout")

  private val classifyError: PartialFunction[Throwable, Result] =
    case Unavailable         => Unhealthy
    case _: TimeoutException => Timeout
    case _: SQLException     => Result.Error("sql")

  private val MaxReadBytes  = 16L * 1024 * 1024
  private val WriteBudget   = 64L * 1024 * 1024
  private val MinWriteBytes = WriteBudget / 1024
  private val CleanupBatch  = 10000
  private val ProbeTimeout  = 5.seconds

  def resource(
      name: String,
      desc: StoreStrategyDesc.Postgresql,
      bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default,
      meter: Meter[IO] = Meter.noop[IO],
      backpressure: StoreBackpressure = StoreBackpressure.unlimited
  ): Resource[IO, Postgresql] =
    withPageSize(name, desc, 1024 * 1024, bufferLimit, meter, backpressure)

  private[remotes] def withPageSize(
      name: String,
      desc: StoreStrategyDesc.Postgresql,
      pageBytes: Int,
      bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default,
      meter: Meter[IO] = Meter.noop[IO],
      backpressure: StoreBackpressure = StoreBackpressure.unlimited
  ): Resource[IO, Postgresql] =
    val tags = Attributes(
      Attribute("remote.name", name),
      Attribute("strategy", "postgresql"),
      Attribute("network", desc.network)
    )
    for
      config  <- Resource.eval(IO.delay(poolConfig(name, desc)))
      pool    <- HikariTransactor.fromHikariConfig[IO](config)
      metrics <- Resource.eval(StoreInstruments.init(meter, tags, classifyError))
      clock   <- Resource.eval(IO.ref(Option.empty[ServerClock]))
      // All operations use one statement in autocommit mode.
      table = Table(desc.table, Transactor.strategy.set(pool, Strategy.void), bufferLimit, clock)
      check  <- Check.periodic(5.seconds)(report(name, "health check", table.check.timeout(ProbeTimeout)))
      budget <- Resource.eval(Semaphore[IO](WriteBudget))
      _      <- meter
        .observableGauge[Long]("lobster_store_postgresql_pending_bytes")
        .withDescription("Bytes reserved for queued and active PostgreSQL writes")
        .withUnit("By")
        .createWithCallback(obs => budget.available.flatMap(n => obs.record(WriteBudget - n, tags)))
      writers    <- Resource.eval(Semaphore[IO]((desc.maxConns / 2).max(1).toLong))
      warning    <- Resource.eval(IO.ref(Option.empty[FiniteDuration]))
      supervisor <- Supervisor[IO]
      store = Postgresql(
        name,
        desc,
        table,
        check,
        supervisor,
        budget,
        writers,
        warning,
        metrics,
        backpressure,
        pageBytes
      )
      cleanup = check.get.ifM(report(name, "cleanup", store.cleanUp).void, IO.unit)
      _ <- Resource.eval(supervisor.supervise((IO.sleep(5.minutes) *> cleanup).foreverM))
    yield store

  private def poolConfig(name: String, desc: StoreStrategyDesc.Postgresql): HikariConfig =
    val source = desc.connectionUri.dataSource
    source.setApplicationName("lobster")
    source.setSocketTimeout(30)
    source.setLogServerErrorDetail(false)
    val config = HikariConfig()
    config.setDataSource(source)
    config.setPoolName(name)
    config.setMaximumPoolSize(desc.maxConns)
    config.setConnectionTimeout(ProbeTimeout.toMillis)
    config.setInitializationFailTimeout(-1L)
    config

  private def report(name: String, task: String, run: IO[Unit]): IO[Boolean] =
    run.as(true).handleErrorWith(error => warn(s"[$name] PostgreSQL $task failed: ${describe(error)}").as(false))

  // The driver can include the entire rejected response in a message or cause.
  private def describe(error: Throwable): String =
    val kind = error.getClass.getSimpleName
    error match
      case sql: SQLException => Option(sql.getSQLState).fold(kind)(state => s"$kind (SQLSTATE $state)")
      case _                 => kind

  private val printer        = Printer.noSpaces.copy(sortKeys = true, escapeNonAscii = true)
  private val readableMethod = "[A-Za-z0-9_.-]{1,64}".r

  // Match Circe's numeric equality, including signed zero and exponents outside BigDecimal's scale range.
  private def canonicalParams(json: Json): Json =
    json
      .mapNumber { number =>
        val decimal = BiggerDecimal.parseBiggerDecimalUnsafe(number.toString)
        JsonNumber.fromDecimalStringUnsafe(decimal.toString)
      }
      .mapArray(_.map(canonicalParams))
      .mapObject(_.mapValues(canonicalParams))

  private def rowKey(network: String, namespace: String, key: Key): String =
    val identity = Json.obj(
      "version"   -> Json.fromInt(2),
      "network"   -> Json.fromString(network),
      "namespace" -> Json.fromString(namespace),
      "method"    -> Json.fromString(key.method),
      "params"    -> key.params.fold(Json.arr())(params => Json.arr(canonicalParams(params))),
      "metadata"  -> Json.fromFields(key.metadata.view.mapValues(Json.fromString))
    )
    val hash   = MessageDigest.getInstance("SHA-256").digest(printer.print(identity).getBytes(UTF_8))
    val method = if readableMethod.matches(key.method) then key.method else "other"
    s"$network:$namespace:$method:${HexFormat.of().formatHex(hash)}"

  // Pair the server time with the local monotonic clock on receipt. Probe latency can shorten
  // a TTL, but neither clock skew between hosts nor a delayed INSERT extends it.
  private final case class ServerClock(serverTime: Instant, received: Deadline):
    def at(expiry: Deadline): Instant = serverTime.plusNanos((expiry - received).toNanos)

  private final class Table(
      name: String,
      database: Transactor[IO],
      bufferLimit: ResponseBufferLimit,
      clock: Ref[IO, Option[ServerClock]]
  ):
    private val table         = Fragment.const0(escapeIdentifier(null, name).toString)
    private val maxValueBytes = Entry.maxEncodedSize(bufferLimit.bytes) + PostgresqlPages.Prefix

    def check: IO[Unit] =
      sql"""SELECT clock_timestamp() WHERE NOT EXISTS (
              SELECT key, value, expires_at FROM $table LIMIT 0
            )"""
        .query[Instant]
        .unique
        .transact(database)
        .flatMap(time => IO.delay(ServerClock(time, Deadline.now)).flatMap(sample => clock.set(Some(sample))))

    // Apply the byte limit before JDBC buffers the result. Only the first hit can exceed the batch budget.
    def select(ids: List[String], read: (String, Int) => IO[Chunk[Byte]]): IO[Map[String, Store.Hit]] =
      sql"""SELECT key, value FROM (
               SELECT key, value, row_number() OVER (ORDER BY n) AS position,
                 sum(octet_length(value)) OVER (ORDER BY n) AS total
               FROM $table JOIN unnest(${ids.toArray}) WITH ORDINALITY AS wanted(k, n) ON key = k
               WHERE expires_at > clock_timestamp() AND octet_length(value) <= $maxValueBytes
             ) AS found WHERE (position = 1 AND total <= $WriteBudget) OR total <= $MaxReadBytes ORDER BY position"""
        .query[Row]
        .to[List]
        .transact(database)
        .map { rows =>
          // SQL bounds the initial fetch. Charge the full size of each paged response in request order.
          rows
            .foldLeft((0L, Map.empty[String, Store.Hit])) { case ((used, hits), row) =>
              val lookup   = PostgresqlPages.lookup(row.value, bufferLimit.bytes, WriteBudget)(read)
              val total    = used + lookup.size
              val admitted = used == 0 || total <= MaxReadBytes
              (total, if admitted then lookup.hit.fold(hits)(hit => hits.updated(row.key, hit)) else hits)
            }
            ._2
        }

    def page(key: String, size: Int): IO[Chunk[Byte]] =
      sql"SELECT value FROM $table WHERE key = $key AND octet_length(value) = $size"
        .query[Array[Byte]]
        .unique
        .transact(database)
        .map(bytes => Chunk.array(bytes))

    def upsert(write: Write, expiry: Deadline, deadline: Deadline): IO[Result] =
      clock.get.flatMap {
        case None         => IO.pure(Unhealthy)
        case Some(sample) =>
          val expiresAt = sample.at(expiry)
          FC.delay(expiry.isOverdue())
            .flatMap {
              case true                         => FC.pure(Expired)
              case _ if !deadline.hasTimeLeft() => FC.pure(Timeout)
              case false                        =>
                val row     = write.head
                val publish = sql"""INSERT INTO $table (key, value, expires_at)
              SELECT ${row.key}, ${row.value}, $expiresAt WHERE $expiresAt > clock_timestamp()
              ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, expires_at = EXCLUDED.expires_at
               WHERE EXCLUDED.expires_at > clock_timestamp()"""
                // One statement publishes all pages or none. Keep old generations through TTL plus a reader grace period.
                val statement = if write.tail.isEmpty then publish
                else
                  val values = write.tail.map(p => fr"(${p.key}, ${p.value})").intercalate(fr",")
                  sql"""WITH saved AS ($publish RETURNING 1)
                      INSERT INTO $table (key, value, expires_at)
                      SELECT p.k, p.v, ${expiresAt.plusSeconds(300)} FROM (VALUES $values) AS p(k,v) CROSS JOIN saved"""
                statement.update.run.map(rows => if rows == 0 then Expired else Result.Stored)
            }
            .transact(database)
      }

    def deleteExpired: IO[Unit] =
      sql"""DELETE FROM $table WHERE ctid = ANY(ARRAY(
              SELECT ctid FROM $table WHERE expires_at <= now() ORDER BY expires_at LIMIT $CleanupBatch FOR UPDATE SKIP LOCKED
            ))""".update.run.transact(database).flatMap { deleted =>
        if deleted == CleanupBatch then deleteExpired else IO.unit
      }
