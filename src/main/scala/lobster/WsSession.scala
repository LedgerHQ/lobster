// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.*
import cats.effect.std.Supervisor
import fs2.Stream
import org.http4s.websocket.WebSocketFrame
import scala.concurrent.duration.*

/**
 * One WebSocket client connection: its output, and the resources that remotes attach to it
 * (one upstream socket per WebSocket remote). The resources live until the client disconnects.
 */
final class WsSession private (
    val output: WsOutput,
    supervisor: Supervisor[IO],
    resources: Ref[IO, Map[Unique.Token, Deferred[IO, Either[Throwable, Any]]]],
    notified: Ref[IO, Long]
):

  /**
   * Writes one notification to the client, and counts it once it is written whole.
   */
  def sendNotification(message: Stream[IO, WebSocketFrame]): IO[Unit] =
    output.send(message ++ Stream.exec(notified.update(_ + 1)))

  def notifications: IO[Long] = notified.get

  /**
   * Returns the resource of `key`, and opens it on the first call. A failed open is not
   * kept, so that the next call tries again.
   */
  def resource[A](key: WsSession.Key[A], open: Resource[IO, A]): IO[A] =
    Deferred[IO, Either[Throwable, Any]].flatMap { fresh =>
      val start =
        supervisor
          .supervise(
            open
              .use(a => fresh.complete(Right(a)) *> IO.never)
              .handleErrorWith(e => resources.update(_ - key.token) *> fresh.complete(Left(e)).void)
          )
          .onError(e => resources.update(_ - key.token) *> fresh.complete(Left(e)).void)

      resources
        .modify { opened =>
          opened.get(key.token) match
            case Some(existing) => (opened, existing.get)
            case None           => (opened + (key.token -> fresh), start *> fresh.get)
        }
        .flatten
        .rethrow
        .map(_.asInstanceOf[A]) // scalafix:ok DisableSyntax.asInstanceOf
    }

object WsSession:

  /**
   * Typed key of a resource attached to a session.
   */
  final class Key[A]:
    private[WsSession] val token = new Unique.Token

  def make(pingInterval: FiniteDuration = 30.seconds): Resource[IO, WsSession] =
    for
      output     <- WsOutput.make(pingInterval)
      supervisor <- Supervisor[IO](await = false)
      resources  <- IO.ref(Map.empty[Unique.Token, Deferred[IO, Either[Throwable, Any]]]).toResource
      notified   <- IO.ref(0L).toResource
    yield WsSession(output, supervisor, resources, notified)
