// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.*
import cats.effect.std.Semaphore
import cats.syntax.all.*
import java.util.concurrent.TimeoutException
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.BucketBoundaries
import org.typelevel.otel4s.metrics.Histogram
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

/**
 * The WebSocket clients of the server: admission, the connection metrics, and the creation of
 * their sessions. Everything that belongs to one connection stays in its [[WsSession]].
 */
final class WsClients private (
    slots: Semaphore[IO],
    connected: Ref[IO, Map[UserAgent, Long]],
    duration: Histogram[IO, Double],
    notifications: Histogram[IO, Long],
    pingInterval: FiniteDuration,
    val maxInFlightPerClient: Int
):

  /**
   * The session of a new client, or `None` when the server already has its maximum of clients.
   * When the session ends, its duration and its number of notifications are recorded.
   */
  def connect(userAgent: UserAgent): Resource[IO, Option[WsSession]] =
    Resource.make(slots.tryAcquire)(slots.release.whenA).flatMap {
      case true  => session(userAgent).map(Some(_))
      case false => Resource.pure(None)
    }

  private def session(userAgent: UserAgent): Resource[IO, WsSession] =
    for
      start <- IO.monotonic.toResource
      _     <- Resource.make(count(userAgent, 1))(_ => count(userAgent, -1))
      // Recorded after the session release, which stops the remotes that send notifications.
      opened <- Resource.makeCase(IO.deferred[WsSession])((opened, exit) =>
        opened.tryGet.flatMap(_.traverse_(record(_, userAgent, start, exit)))
      )
      session <- WsSession.make(pingInterval).evalTap(opened.complete)
    yield session

  private def count(userAgent: UserAgent, delta: Long): IO[Unit] =
    connected.update(m => m.updated(userAgent, m.getOrElse(userAgent, 0L) + delta))

  private def record(
      session: WsSession,
      userAgent: UserAgent,
      start: FiniteDuration,
      exit: Resource.ExitCase
  ): IO[Unit] =
    for
      end  <- IO.monotonic
      code <- session.output.closeCode
      sent <- session.notifications
      reason = Attribute("close_reason", WsClients.closeReason(code, exit))
      _ <- duration.record((end - start).toMillis / 1000.0, userAgent.attribute, reason)
      _ <- notifications.record(sent, userAgent.attribute, reason)
    yield ()

object WsClients:

  // Ember answers the close frame of the client itself and interrupts the pipe, or fails the read
  // when the client closes its socket first: both are a client that left. Only the idle timeout differs.
  def closeReason(code: Option[Int], exit: Resource.ExitCase): String =
    code match
      case Some(WsCloseCode.ServiceRestart) => "upstream"
      case Some(_)                          => "error"
      case None                             =>
        exit match
          case Resource.ExitCase.Errored(_: TimeoutException) => "idle"
          case _                                              => "client"

  def make(
      meter: Meter[IO],
      maxClients: Int = 10_000,
      maxInFlightPerClient: Int = 64,
      pingInterval: FiniteDuration = 30.seconds
  ): Resource[IO, WsClients] =
    for
      slots     <- Semaphore[IO](maxClients.toLong).toResource
      connected <- IO.ref(Map.empty[UserAgent, Long]).toResource
      _         <- meter
        .observableGauge[Long]("lobster_ws_clients")
        .withDescription("Number of connected WebSocket clients")
        .withUnit("{client}")
        .createWithCallback(m => connected.get.flatMap(_.toList.traverse_((ua, n) => m.record(n, ua.attribute))))
      duration <- meter
        .histogram[Double]("lobster_ws_connection_duration")
        .withDescription("Duration of a WebSocket client connection, recorded when it closes")
        .withUnit("s")
        .withExplicitBucketBoundaries(
          BucketBoundaries(1, 10, 30, 60, 300, 900, 1800, 3600, 10_800, 21_600, 43_200, 86_400)
        )
        .create
        .toResource
      notifications <- meter
        .histogram[Long]("lobster_ws_connection_notifications")
        .withDescription("Number of notifications sent to a WebSocket client, recorded when its connection closes")
        .withUnit("{notification}")
        .withExplicitBucketBoundaries(
          BucketBoundaries(0, 1, 10, 100, 1_000, 10_000, 100_000, 1_000_000)
        )
        .create
        .toResource
    yield WsClients(slots, connected, duration, notifications, pingInterval, maxInFlightPerClient)
