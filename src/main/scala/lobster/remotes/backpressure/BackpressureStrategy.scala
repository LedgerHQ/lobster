// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.ResourceIO
import java.time.Instant
import lobster.desc.BackpressureStrategyDesc
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.FiniteDuration

/**
 * Rate-limit accounting surfaced on rejection, rendered into the standard
 * `X-RateLimit-*` and `Retry-After` headers by the frontend.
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
  case Admitted
  case Rejected(rateLimit: RateLimitInfo)

/**
 * Pluggable admission policy for a remote or a store.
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

object BackpressureStrategy:
  def resource(desc: BackpressureStrategyDesc, name: String, meter: Meter[IO]): ResourceIO[BackpressureStrategy] =
    desc match
      case d: BackpressureStrategyDesc.TokenBucket => TokenBucket.resource(d.capacity, d.refresh, name, meter)
