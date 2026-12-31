// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Outcome
import cats.syntax.all.*
import lobster.remotes.Store.Entry
import lobster.remotes.Store.Key
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.metrics.*
import scala.concurrent.duration.FiniteDuration

private[remotes] final class StoreInstruments private (
    attributes: Attributes,
    operations: Counter[IO, Long],
    duration: Histogram[IO, Double],
    classifyError: PartialFunction[Throwable, StoreInstruments.Result]
):
  import StoreInstruments.*

  private val get = attributes + Attribute("operation", "get")
  private val set = attributes + Attribute("operation", "set")

  private def record(base: Attributes, method: Attribute[String], result: Result, seconds: Double): IO[Unit] =
    val timing = base + Attribute("outcome", result.outcome)
    val count  = result.reason.fold(timing)(r => timing + Attribute("reason", r)) + method
    operations.inc(count) *> duration.record(seconds, timing)

  private def observe[A](start: FiniteDuration, run: IO[A])(report: (Either[Result, A], Double) => IO[Unit]): IO[A] =
    run.guaranteeCase { outcome =>
      IO.monotonic.flatMap { end =>
        val seconds = (end - start).toNanos / 1e9
        outcome match
          case Outcome.Succeeded(value) => value.flatMap(v => report(Right(v), seconds))
          case Outcome.Canceled()       => report(Left(Result.Canceled), seconds)
          case Outcome.Errored(error)   =>
            val result = classifyError.applyOrElse(error, _ => Result.Error("other"))
            report(Left(result), seconds)
      }
    }

  // One observation per distinct lookup. All keys in a batch share the same elapsed time.
  def read(keys: List[Key])(run: IO[Either[Result.Skipped, Map[Key, Entry]]]): IO[Map[Key, Entry]] =
    IO.monotonic.flatMap { start =>
      observe(start, run) { (outcome, seconds) =>
        val lookup = outcome.flatten
        keys.traverse_ { key =>
          val result = lookup.fold(
            identity,
            entries =>
              entries.get(key) match
                case None                       => Result.Miss("not_returned")
                case Some(entry) if entry.valid => Result.Hit
                case Some(_)                    => Result.Miss("invalid")
          )
          record(get, methodTag(key.method), result, seconds)
        }
      }.map(_.getOrElse(Map.empty))
    }

  def startWrite(method: String): IO[Write] =
    IO.monotonic.map(start => Write(start, methodTag(method)))

  final class Write(start: FiniteDuration, method: Attribute[String]):
    def apply(run: IO[Result]): IO[Unit] =
      observe(start, run)((outcome, seconds) => record(set, method, outcome.merge, seconds)).void

private[remotes] object StoreInstruments:
  // Use stable labels, never an exception message or a request value.
  type Reason = String & Singleton

  enum Result(val outcome: String, val reason: Option[String] = None):
    case Hit                  extends Result("hit")
    case Miss(why: Reason)    extends Result("miss", Some(why))
    case Stored               extends Result("success")
    case Skipped(why: Reason) extends Result("skipped", Some(why))
    case Error(why: Reason)   extends Result("error", Some(why))
    case Canceled             extends Result("canceled")

  private def methodTag(method: String): Attribute[String] =
    Attribute("method", if method.length <= 64 then method else "other")

  def init(
      meter: Meter[IO],
      attributes: Attributes,
      classifyError: PartialFunction[Throwable, Result] = PartialFunction.empty
  ): IO[StoreInstruments] =
    for
      operations <- meter
        .counter[Long]("lobster_store_operation_number")
        .withDescription("Store lookups per distinct key and completed writes by operation, outcome and reason")
        .withUnit("{operation}")
        .create
      duration <- meter
        .histogram[Double]("lobster_store_operation_duration")
        .withDescription("Store operation duration per key")
        .withUnit("s")
        .withExplicitBucketBoundaries(
          BucketBoundaries(0.00001, 0.0001, 0.001, 0.005, 0.01, 0.05, 0.1, 0.3, 1.0, 2.0, 5.0, 10.0)
        )
        .create
    yield StoreInstruments(attributes, operations, duration, classifyError)

  val noop: StoreInstruments =
    StoreInstruments(Attributes.empty, Counter.noop[IO, Long], Histogram.noop[IO, Double], PartialFunction.empty)
