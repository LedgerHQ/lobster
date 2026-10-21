// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.*
import cats.effect.std.Semaphore
import cats.syntax.all.*
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

/**
 * The WebSocket clients of the server: admission, the `lobster_ws_clients` gauge, and the
 * creation of their sessions. Everything that belongs to one connection stays in its [[WsSession]].
 */
final class WsClients private (
    slots: Semaphore[IO],
    pingInterval: FiniteDuration,
    val maxInFlightPerClient: Int
):

  /**
   * The session of a new client, or `None` when the server already has its maximum of clients.
   */
  def connect: Resource[IO, Option[WsSession]] =
    Resource.make(slots.tryAcquire)(slots.release.whenA).flatMap {
      case true  => WsSession.make(pingInterval).map(Some(_))
      case false => Resource.pure(None)
    }

object WsClients:

  def make(
      meter: Meter[IO],
      maxClients: Int = 10_000,
      maxInFlightPerClient: Int = 64,
      pingInterval: FiniteDuration = 30.seconds
  ): Resource[IO, WsClients] =
    for
      slots <- Semaphore[IO](maxClients.toLong).toResource
      _     <- meter
        .observableGauge[Long]("lobster_ws_clients")
        .withDescription("Number of connected WebSocket clients")
        .withUnit("{client}")
        .createWithCallback(m => slots.available.flatMap(free => m.record(maxClients - free)))
    yield WsClients(slots, pingInterval, maxInFlightPerClient)
