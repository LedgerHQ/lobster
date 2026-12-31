// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.effect.IO
import cats.effect.ResourceIO
import cats.effect.std.Supervisor
import lobster.*

/**
 * Copy HTTP requests without sharing the primary response's lifetime or a WebSocket session.
 */
final class Mirror private (
    primary: Remote,
    shadow: Remote,
    supervisor: Supervisor[IO]
) extends Remote:
  override def healthCheck: Check                = primary.healthCheck
  override def dependencies: Map[String, Remote] = Map("Primary" -> primary, "Shadow" -> shadow)

  private def dispatch(req: RPCRequest): IO[Unit] =
    // Run the lazy shadow stream in the background. Neither its output nor its errors reach the caller.
    IO.defer(shadow.healthCheck.get)
      .flatMap { healthy =>
        IO.whenA(healthy)(supervisor.supervise(IO.defer(shadow(req).drain).attempt.void).void)
      }
      .attempt
      .void

  override def apply(req: RPCRequest): ResponseStream = req.transport match
    case Transport.Http  => dispatch(req).thenRespond(primary(req))
    case _: Transport.Ws => primary(req)

object Mirror:
  def resource(primary: Remote, shadow: Remote): ResourceIO[Remote] =
    Supervisor[IO].map(new Mirror(primary, shadow, _))
