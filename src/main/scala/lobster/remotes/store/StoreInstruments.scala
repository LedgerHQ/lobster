// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Outcome
import cats.syntax.all.*
import java.sql.SQLException
import java.util.concurrent.TimeoutException
import lobster.remotes.Store.Entry
import lobster.remotes.Store.Key
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.metrics.*
import scala.concurrent.duration.FiniteDuration

private[remotes] final class StoreInstruments private (
    val attributes: Attributes,
    operations: Counter[IO, Long],
    duration: Histogram[IO, Double],
    written: Counter[IO, Long]
):
  import StoreInstruments.*

  private val get = attributes + Attribute("operation", "get")
  private val set = attributes + Attribute("operation", "set")

  private def record(base: Attributes, result: Result, seconds: Double): IO[Unit] =
    val attrs = base + Attribute("outcome", result.outcome)
    val tags  = result.reason.fold(attrs)(r => attrs + Attribute("reason", r))
    operations.inc(tags) *> duration.record(seconds, tags)

  private def observe[A](start: FiniteDuration, run: IO[A])(report: (Either[Result, A], Double) => IO[Unit]): IO[A] =
    run.guaranteeCase { outcome =>
      IO.monotonic.flatMap { end =>
        val seconds = (end - start).toNanos / 1e9
        outcome match
          case Outcome.Succeeded(value) => value.flatMap(v => report(Right(v), seconds))
          case Outcome.Canceled()       => report(Left(Result.Canceled), seconds)
          case Outcome.Errored(error)   =>
            val result = error match
              case _: Store.Unavailable => Result.Unhealthy
              case _: TimeoutException  => Result.Timeout
              case _: SQLException      => Result.SqlError
              case _                    => Result.Error
            report(Left(result), seconds)
      }
    }

  // One observation per distinct lookup. All keys in a batch share the same elapsed time.
  def read(keys: List[Key])(run: IO[Map[Key, Entry]]): IO[Map[Key, Entry]] =
    IO.monotonic.flatMap { start =>
      observe(start, run) { (outcome, seconds) =>
        keys.traverse_ { key =>
          val result = outcome.fold(
            identity,
            entries =>
              entries.get(key) match
                case None                       => Result.Miss
                case Some(entry) if entry.valid => Result.Hit
                case Some(_)                    => Result.Invalid
          )
          record(get + methodTag(key.method), result, seconds)
        }
      }
    }

  // Keep only bounded tags and byte count while a write waits for a connection.
  def startWrite(method: String, size: Int): IO[Write] =
    IO.monotonic.map(start => Write(start, set + methodTag(method), size))

  final class Write(start: FiniteDuration, tags: Attributes, size: Int):
    def apply(run: IO[Result]): IO[Unit] =
      observe(start, run) { (outcome, seconds) =>
        val result = outcome.merge
        record(tags, result, seconds) *> written.add(size.toLong, tags).whenA(result == Result.Stored)
      }.void

private[remotes] object StoreInstruments:
  enum Result(val outcome: String, val reason: Option[String] = None):
    case Hit       extends Result("hit")
    case Miss      extends Result("miss", Some("not_returned"))
    case Invalid   extends Result("miss", Some("invalid"))
    case Stored    extends Result("success")
    case Expired   extends Result("skipped", Some("expired"))
    case Capacity  extends Result("skipped", Some("capacity"))
    case Unhealthy extends Result("skipped", Some("unhealthy"))
    case Timeout   extends Result("error", Some("timeout"))
    case SqlError  extends Result("error", Some("sql"))
    case Error     extends Result("error", Some("other"))
    case Canceled  extends Result("canceled")

  private def methodTag(method: String): Attribute[String] =
    Attribute("method", if method.length <= 64 then method else "other")

  def init(meter: Meter[IO], attributes: Attributes): IO[StoreInstruments] =
    for
      operations <- meter
        .counter[Long]("lobster_store_operation_number")
        .withDescription("Store lookups per distinct key and completed writes by operation, outcome and reason")
        .withUnit("{operation}")
        .create
      duration <- meter
        .histogram[Double]("lobster_store_operation_duration")
        .withDescription("Store operation duration per key, including queue and connection wait")
        .withUnit("s")
        .withExplicitBucketBoundaries(
          BucketBoundaries(0.00001, 0.0001, 0.001, 0.005, 0.01, 0.05, 0.1, 0.3, 1.0, 2.0, 5.0, 10.0)
        )
        .create
      written <- meter
        .counter[Long]("lobster_store_written_bytes")
        .withDescription("Response bytes accepted by the store, excluding metadata")
        .withUnit("By")
        .create
    yield StoreInstruments(attributes, operations, duration, written)

  val noop: StoreInstruments =
    StoreInstruments(Attributes.empty, Counter.noop[IO, Long], Histogram.noop[IO, Double], Counter.noop[IO, Long])
