// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import io.circe.Json
import org.http4s.Status
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Counter
import org.typelevel.otel4s.metrics.Meter

/**
 * Guards an inner remote with a pluggable [[BackpressureStrategy]].
 *
 * Each incoming request debits one token per JSON-RPC call from the strategy, all-or-nothing.
 * When the strategy admits, the request is forwarded to `guarded` and the response carries
 * `X-RateLimit-*` headers. When it refuses, the node returns a `Found(429)` whose body
 * contains a JSON-RPC error per request in the batch.
 */
class Backpressure(
    guarded: Remote,
    strategy: BackpressureStrategy,
    instruments: BackpressureInstruments = BackpressureInstruments.noop
) extends Remote:

  override def apply(req: HttpRequest): IO[RouteResult] =
    val cost = req.body.values.size.toLong // N tokens, one per JSON-RPC call
    strategy.acquire(cost).flatMap {
      case Admission.Admitted(rl) =>
        guarded(req).map {
          case RouteResult.Found(resp, _) => RouteResult.Found(resp, Some(rl))
          case other                      => other
        }
      case Admission.Rejected(rl) =>
        val data = Json.obj(
          "limit"      -> Json.fromLong(rl.limit),
          "resetAt"    -> Json.fromLong(rl.resetAt.getEpochSecond),
          "retryAfter" -> Json.fromLong(rl.retryAfter.toSeconds)
        )
        val errorStream = fs2.Stream
          .emits(req.body.values.toList)
          .map(r =>
            ResponseFrame
              .lobsterErrorResponse(r.id, JrpcErrors.rateLimitExhausted(data))
          )
        instruments.recordRejected(cost).as(RouteResult.Found(HttpResponse(Status.TooManyRequests, errorStream), None))
    }

  override def healthCheck: Check = guarded.healthCheck

  override def dependencies: Map[String, Remote] = Map("guarded" -> guarded)

case class BackpressureInstruments(rejected: Counter[IO, Long]):
  private val nameAttribute = Attribute("remote.name", "backpressure")

  def recordRejected(cost: Long): IO[Unit] = rejected.add(cost, nameAttribute)

object BackpressureInstruments:
  def init(meter: Meter[IO]): IO[BackpressureInstruments] =
    meter
      .counter[Long]("lobster_backpressure_rejected_number")
      .withDescription("Number of JSON-RPC calls rejected by backpressure")
      .withUnit("{request}")
      .create
      .map(BackpressureInstruments(_))

  def noop: BackpressureInstruments = BackpressureInstruments(Counter.noop[IO, Long])
