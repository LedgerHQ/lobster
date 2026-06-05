// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Ref
import cats.effect.ResourceIO
import cats.syntax.all.*
import java.time.LocalTime
import java.time.ZonedDateTime
import lobster.desc.RefreshConfig
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

/**
 * Token-bucket [[BackpressureStrategy]].
 *
 * A shared count of remaining tokens is held in a [[Ref]] and periodically reset to `capacity`
 * by a background fiber (see [[TokenBucket.resource]]). Each [[acquire]] atomically debits the
 * request cost, all-or-nothing.
 *
 * The refill schedule is a wall-clock grid spaced `refresh.interval` apart, phase-aligned to
 * `refresh.time` (in `refresh.zone`) when present — only `time mod interval` matters, so the
 * first refill is always at most one interval away (never a dead period). When `time` is absent
 * the grid is phased to process startup.
 */
class TokenBucket private (
    capacity: Long,
    tokens: Ref[IO, Long],
    nextRefill: Ref[IO, Option[FiniteDuration]]
) extends BackpressureStrategy:

  override def acquire(cost: Long): IO[Admission] =
    tokens
      .modify { current =>
        if current >= cost then (current - cost, None)
        else (current, Some(current)) // rejected: report the tokens still available
      }
      .flatMap {
        case None            => IO.pure(Admission.Admitted)
        case Some(remaining) => rejection(remaining).map(info => Admission.Rejected(Some(info)))
      }

  /**
   * Assemble rate-limit accounting for a rejection: retry hint from the monotonic deadline, reset
   *  as a wall-clock instant.
   */
  private def rejection(remaining: Long): IO[RateLimitInfo] =
    (IO.monotonic, IO.realTimeInstant, nextRefill.get).mapN { (now, wallClock, next) =>
      val retryAfter = next.map(deadline => if deadline > now then deadline - now else 0.nanos).getOrElse(0.nanos)
      RateLimitInfo(
        limit = capacity,
        remaining = remaining,
        resetAt = wallClock.plusSeconds(retryAfter.toSeconds),
        retryAfter = retryAfter
      )
    }

object TokenBucket:

  private val nameAttribute = Attribute("remote.name", "backpressure")

  /**
   * Delay from `now` to the next point of the `time`-anchored grid spaced `interval` apart.
   * Result is in `(0, interval]` — exactly `interval` when `now` already sits on a grid point,
   * so a refill never double-fires at startup. Computed on the wall clock in `now`'s zone, so
   * it is DST-correct.
   */
  def nextRefillDelay(now: ZonedDateTime, time: LocalTime, interval: FiniteDuration): FiniteDuration =
    val anchor = now.toLocalDate.atTime(time).atZone(now.getZone)
    val step   = interval.toNanos
    val since  = java.time.Duration.between(anchor, now).toNanos // may be negative when anchor is in the future
    val mod    = ((since % step) + step) % step // positive modulo
    val delay  = if mod == 0 then step else step - mod
    FiniteDuration(delay, NANOSECONDS)

  def resource(capacity: Long, refresh: RefreshConfig, meter: Meter[IO]): ResourceIO[BackpressureStrategy] =
    for
      tokens     <- Ref.of[IO, Long](capacity).toResource // starts full
      nextRefill <- Ref.of[IO, Option[FiniteDuration]](None).toResource
      _          <- meter
        .observableGauge[Long]("lobster_backpressure_tokens_available")
        .withDescription("Tokens currently available in the backpressure bucket")
        .withUnit("{token}")
        .createWithCallback(measurement => tokens.get.flatMap(measurement.record(_, nameAttribute)))
      _ <- refillLoop(tokens, nextRefill, capacity, refresh).background
    yield new TokenBucket(capacity, tokens, nextRefill)

  private def refillLoop(
      tokens: Ref[IO, Long],
      nextRefill: Ref[IO, Option[FiniteDuration]],
      capacity: Long,
      refresh: RefreshConfig
  ): IO[Unit] =
    def deadlineAndSleep(delay: FiniteDuration): IO[Unit] =
      IO.monotonic.flatMap(now => nextRefill.set(Some(now + delay))) >> IO.sleep(delay)

    val firstDelay: IO[FiniteDuration] = refresh.time match
      case None       => IO.pure(refresh.interval)
      case Some(time) =>
        IO.realTimeInstant.map(instant => nextRefillDelay(instant.atZone(refresh.zone), time, refresh.interval))

    firstDelay.flatMap { initial =>
      deadlineAndSleep(initial) >> (tokens.set(capacity) >> deadlineAndSleep(refresh.interval)).foreverM
    }
