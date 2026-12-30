// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import _root_.scribe.cats.io.*
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Semaphore
import cats.effect.std.Supervisor
import cats.syntax.all.*
import com.zaxxer.hikari.HikariConfig
import fs2.Chunk
import io.circe.Json
import io.circe.Printer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.sql.SQLException
import java.time.Instant
import java.util.HexFormat
import lobster.desc.StoreStrategyDesc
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
    metrics: StoreInstruments
) extends StoreStrategy:
  import Postgresql.*

  def getAll(keys: List[Key]): IO[Map[Key, Entry]] =
    if keys.isEmpty then IO.pure(Map.empty)
    else
      IO.defer {
        metrics
          .read(keys) {
            healthCheck.get.ifM(
              IO.defer {
                val indexed = keys.map(k => rowKey(desc.network, name, k) -> k)
                val lookup  = indexed.toMap
                table.select(indexed.map(_._1)).map(_.map((id, entry) => lookup(id) -> entry))
              }.timeoutAndForget(desc.readTimeout),
              IO.raiseError(new Store.Unavailable("PostgreSQL store unavailable"))
            )
          }
          .adaptError {
            case unavailable: Store.Unavailable => unavailable
            case error                          => new RuntimeException(describe(error))
          }
      }

  def put(key: Key, response: StoredResponse): IO[Unit] =
    metrics.startWrite(key.method).flatMap { write =>
      healthCheck.get.ifM(
        IO.defer {
          if response.expiry.isOverdue() then write(IO.pure(Result.Expired))
          else submit(rowKey(desc.network, name, key), response, desc.writeTimeout.fromNow, write)
        },
        write(IO.pure(Result.Unhealthy))
      )
    }

  // Only the compact key crosses the async boundary. Reserve bytes before the supervisor retains the entry.
  private def submit(id: String, response: StoredResponse, deadline: Deadline, measure: metrics.Write): IO[Unit] =
    val entry  = response.entry
    val weight = (entry.bytes.length.toLong + entry.metadata.fold(0)(_.size) + 2L * id.length).max(MinWriteBytes)
    val write  = IO.defer {
      val remaining = deadline.timeLeft
      if remaining <= Duration.Zero then IO.pure(Result.Timeout)
      else writers.permit.use(_ => table.upsert(id, response, deadline)).timeout(remaining)
    }
    IO.uncancelable { _ =>
      budget.tryAcquireN(weight).flatMap {
        case false => measure(IO.pure(Result.Capacity))
        case true  =>
          val release = budget.releaseN(weight)
          // timeout waits for cancellation: JDBC can still hold the bytes and connection during cancellation.
          supervisor.supervise(measure(write).handleErrorWith(warnSometimes).guarantee(release)).void.onError {
            case _ =>
              release
          }
      }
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
  private val MaxReadBytes  = 16L * 1024 * 1024
  private val WriteBudget   = 64L * 1024 * 1024
  private val MinWriteBytes = WriteBudget / 1024
  private val CleanupBatch  = 10000
  private val ProbeTimeout  = 5.seconds

  def resource(
      name: String,
      desc: StoreStrategyDesc.Postgresql,
      bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default,
      meter: Meter[IO] = Meter.noop[IO]
  ): Resource[IO, Postgresql] =
    val tags = Attributes(
      Attribute("remote.name", name),
      Attribute("strategy", "postgresql"),
      Attribute("network", desc.network)
    )
    for
      config  <- Resource.eval(IO.delay(poolConfig(name, desc)))
      pool    <- HikariTransactor.fromHikariConfig[IO](config)
      metrics <- Resource.eval(StoreInstruments.init(meter, tags))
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
      store   = Postgresql(name, desc, table, check, supervisor, budget, writers, warning, metrics)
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

  private def rowKey(network: String, namespace: String, key: Key): String =
    val identity = Json.obj(
      "version"   -> Json.fromInt(2),
      "network"   -> Json.fromString(network),
      "namespace" -> Json.fromString(namespace),
      "method"    -> Json.fromString(key.method),
      "params"    -> key.params.fold(Json.arr())(Json.arr(_)), // absent and explicit null differ
      "metadata"  -> Json.fromFields(key.metadata.view.mapValues(Json.fromString))
    )
    val hash   = MessageDigest.getInstance("SHA-256").digest(printer.print(identity).getBytes(UTF_8))
    val method = if readableMethod.matches(key.method) then key.method else "other"
    s"$network:$namespace:$method:${HexFormat.of().formatHex(hash)}"

  // Pair the server time with the local monotonic clock on receipt. Probe latency can shorten
  // a TTL, but neither clock skew between hosts nor a delayed INSERT extends it.
  private final case class ServerClock(serverTime: Instant, received: Deadline):
    def at(expiry: Deadline): Instant = serverTime.plusNanos((expiry - received).toNanos)

  private final case class Row(key: String, bytes: Array[Byte], from: Int, to: Int, metadata: Option[Array[Byte]])

  private final class Table(
      name: String,
      database: Transactor[IO],
      bufferLimit: ResponseBufferLimit,
      clock: Ref[IO, Option[ServerClock]]
  ):
    private val table = Fragment.const0(escapeIdentifier(null, name).toString)

    def check: IO[Unit] =
      sql"""SELECT clock_timestamp() WHERE NOT EXISTS (
              SELECT key, value, id_from, id_to, metadata, expires_at FROM $table LIMIT 0
            )"""
        .query[Instant]
        .unique
        .transact(database)
        .flatMap(time => IO.delay(ServerClock(time, Deadline.now)).flatMap(sample => clock.set(Some(sample))))

    // Apply the byte limit before JDBC buffers the result. Only the first hit can exceed the batch budget.
    def select(ids: List[String]): IO[Map[String, Entry]] =
      sql"""SELECT key, value, id_from, id_to, metadata FROM (
               SELECT kept.*, row_number() OVER (ORDER BY n) AS position,
                 sum(octet_length(value)::bigint + coalesce(octet_length(metadata), 0)) OVER (ORDER BY n) AS total
               FROM $table AS kept JOIN unnest(${ids.toArray}) WITH ORDINALITY AS wanted(k, n) ON key = k
               WHERE expires_at > clock_timestamp() AND octet_length(value) <= ${bufferLimit.bytes}
             ) AS found WHERE (position = 1 AND total <= $WriteBudget) OR total <= $MaxReadBytes"""
        .query[Row]
        .map(row => row.key -> Entry(row.bytes, (row.from, row.to), row.metadata.map(Chunk.array(_))))
        .toMap
        .transact(database)

    def upsert(id: String, response: StoredResponse, deadline: Deadline): IO[Result] =
      val Entry(bytes, (from, to), metadata) = response.entry
      clock.get.flatMap {
        case None         => IO.pure(Result.Unhealthy)
        case Some(sample) =>
          val expiresAt = sample.at(response.expiry)
          FC.delay(response.expiry.isOverdue())
            .flatMap {
              case true                         => FC.pure(Result.Expired)
              case _ if !deadline.hasTimeLeft() => FC.pure(Result.Timeout)
              case false                        =>
                val extra = metadata.map(_.toArray)
                sql"""INSERT INTO $table (key, value, id_from, id_to, metadata, expires_at)
              SELECT $id, $bytes, $from, $to, $extra, $expiresAt WHERE $expiresAt > clock_timestamp()
              ON CONFLICT (key) DO UPDATE SET
                value = EXCLUDED.value, id_from = EXCLUDED.id_from, id_to = EXCLUDED.id_to,
                metadata = EXCLUDED.metadata, expires_at = EXCLUDED.expires_at
              WHERE EXCLUDED.expires_at > clock_timestamp()""".update.run
                  .map(rows => if rows == 0 then Result.Expired else Result.Stored)
            }
            .transact(database)
      }

    def deleteExpired: IO[Unit] =
      sql"""DELETE FROM $table WHERE ctid = ANY(ARRAY(
              SELECT ctid FROM $table WHERE expires_at <= now() ORDER BY expires_at LIMIT $CleanupBatch FOR UPDATE SKIP LOCKED
            ))""".update.run.transact(database).flatMap { deleted =>
        if deleted == CleanupBatch then deleteExpired else IO.unit
      }
