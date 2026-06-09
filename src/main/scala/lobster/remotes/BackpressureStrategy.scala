// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import java.time.Instant
import scala.concurrent.duration.FiniteDuration

/**
 * Rate-limit accounting surfaced on every admission and rejection, rendered into the standard
 * `X-RateLimit-*` headers by the frontend (plus `Retry-After` on rejections).
 *
 *   - `limit`      total quota authorized for the window (e.g. token-bucket capacity)
 *   - `remaining`  units still available in the current window (0 ≤ remaining < cost on rejection)
 *   - `resetAt`    wall-clock instant the quota next refills (rendered as a UNIX timestamp)
 *   - `retryAfter` time until that reset
 */
case class RateLimitInfo(
    limit: Long,
    remaining: Long,
    resetAt: Instant,
    retryAfter: FiniteDuration
)

/**
 * Outcome of asking a [[BackpressureStrategy]] to admit a request.
 */
enum Admission:
  case Admitted(rateLimit: RateLimitInfo)
  case Rejected(rateLimit: RateLimitInfo)

/**
 * Pluggable admission policy guarding a [[Backpressure]] remote.
 *
 * Implementations decide, per incoming request, whether it may proceed. The baseline
 * implementation is [[TokenBucket]]; new algorithms can be added without touching the
 * [[Backpressure]] node or the interpreter wiring.
 */
trait BackpressureStrategy:
  /**
   * Attempt to admit a request costing `cost` token units (one per JSON-RPC call).
   */
  def acquire(cost: Long): IO[Admission]
