// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.effect.IO
import cats.effect.Resource
import cats.effect.ResourceIO
import cats.effect.std.Semaphore
import cats.effect.std.Supervisor
import lobster.*
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Counter
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.FiniteDuration

/**
 * Copy HTTP requests without sharing the primary response's lifetime or a WebSocket session.
 */
final class Mirror private (
    primary: Remote,
    shadow: Remote,
    supervisor: Supervisor[IO],
    slots: Semaphore[IO],
    timeout: FiniteDuration,
    name: String,
    copies: Counter[IO, Long]
) extends Remote:
  override def healthCheck: Check                = primary.healthCheck
  override def dependencies: Map[String, Remote] = Map("Primary" -> primary, "Shadow" -> shadow)

  private val remoteName                        = Attribute("remote.name", name)
  private def record(outcome: String): IO[Unit] =
    copies.inc(remoteName, Attribute("outcome", outcome)).attempt.void

  private def copyRequest(req: RPCRequest): IO[Unit] =
    IO.defer(shadow(req).drain)
      .attempt
      .map(_.fold(_ => "failed", _ => "drained"))
      .timeoutTo(timeout, IO.pure("timeout"))
      .flatMap(record)

  private def dispatch(req: RPCRequest): IO[Unit] =
    IO.defer(shadow.healthCheck.get)
      .flatMap {
        case false => record("unhealthy")
        case true  =>
          // Transfer the permit to the supervised copy atomically. Never wait for capacity.
          IO.uncancelable { _ =>
            slots.tryAcquire.flatMap {
              case false => record("saturated")
              case true  =>
                supervisor.supervise(copyRequest(req).guarantee(slots.release)).void.onError(_ => slots.release)
            }
          }
      }
      .handleErrorWith(_ => record("failed"))

  override def apply(req: RPCRequest): ResponseStream = req.transport match
    case Transport.Http  => dispatch(req).thenRespond(primary(req))
    case _: Transport.Ws => primary(req)

object Mirror:
  def resource(
      primary: Remote,
      shadow: Remote,
      name: String,
      maxConcurrent: Int,
      timeout: FiniteDuration,
      meter: Meter[IO]
  ): ResourceIO[Remote] =
    for
      slots      <- Resource.eval(Semaphore[IO](maxConcurrent.toLong))
      supervisor <- Supervisor[IO]
      copies     <- Resource.eval(
        meter
          .counter[Long]("lobster_mirror_request_number")
          .withDescription("HTTP mirror outcomes per request or batch. Drained includes JSON-RPC errors.")
          .withUnit("{request}")
          .create
      )
    yield new Mirror(primary, shadow, supervisor, slots, timeout, name, copies)
