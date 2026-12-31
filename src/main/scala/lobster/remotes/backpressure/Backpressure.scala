// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import io.circe.Json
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

  override def apply(req: RPCRequest): ResponseStream =
    val cost = req.body.values.size.toLong
    strategy.acquire(cost).respond {
      case Admission.Admitted =>
        guarded(req)
      case Admission.Rejected(rl) =>
        val data = Json.obj(
          "limit"      -> Json.fromLong(rl.limit),
          "resetAt"    -> Json.fromLong(rl.resetAt.getEpochSecond),
          "retryAfter" -> Json.fromLong(rl.retryAfter.toSeconds)
        )
        instruments.recordRejected(req.body.parsed).thenRespond {
          ResponseStream.errors(req.body.toList.map(_.id), JrpcErrors.rateLimitExhausted(data))
        }
    }

  override def healthCheck: Check = guarded.healthCheck

  override def dependencies: Map[String, Remote] = Map("guarded" -> guarded)

case class BackpressureInstruments(name: String, rejected: Counter[IO, Long]):
  private val nameAttribute = Attribute("remote.name", name)

  // One token is debited per JSON-RPC call, so the per-method count is the call count.
  def recordRejected(body: RequestBody): IO[Unit] =
    Instruments.addByMethod(rejected, body.toList, Seq(nameAttribute, BackpressureInstruments.remoteScope))

  def recordRejected(method: String): IO[Unit] =
    rejected.add(1L, Seq(nameAttribute, BackpressureInstruments.storeScope, Attribute("method", method)))

object BackpressureInstruments:
  private val remoteScope = Attribute("scope", "remote")
  private val storeScope  = Attribute("scope", "store")

  def init(name: String, meter: Meter[IO]): IO[BackpressureInstruments] =
    meter
      .counter[Long]("lobster_backpressure_rejected_number")
      .withDescription("Rejected JSON-RPC calls or skipped store operations by scope")
      .withUnit("{request}")
      .create
      .map(BackpressureInstruments(name, _))

  def noop: BackpressureInstruments = BackpressureInstruments("backpressure", Counter.noop[IO, Long])
