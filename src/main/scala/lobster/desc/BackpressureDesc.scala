// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import java.time.LocalTime
import java.time.ZoneId
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration

/**
 * Refill schedule for a token-bucket-style backpressure strategy.
 *
 * `interval` is the spacing of the refill grid (validated to be <= 1 day). `time` is an optional
 * wall-clock anchor for the grid's phase, interpreted in `zone` (default UTC); only
 * `time mod interval` is significant. When `time` is absent the grid is phased to process startup.
 */
case class RefreshConfig(
    interval: FiniteDuration,
    time: Option[LocalTime] = None,
    zone: ZoneId = ZoneId.of("UTC")
)

/**
 * Pluggable, config-level description of a backpressure strategy (discriminated by `type` in TOML).
 */
sealed trait BackpressureStrategyDesc:
  def validate: Either[String, Unit]

object BackpressureStrategyDesc:
  case class TokenBucket(capacity: Long, refresh: RefreshConfig) extends BackpressureStrategyDesc:
    def validate: Either[String, Unit] =
      Either.cond(
        capacity > 0 && refresh.interval > Duration.Zero,
        (),
        "TokenBucket needs a positive capacity and refresh interval"
      )
