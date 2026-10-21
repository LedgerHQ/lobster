// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.*
import cats.effect.std.Queue
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Stream
import org.http4s.websocket.WebSocketFrame
import scala.concurrent.duration.*

// RFC 6455 §7.4.1 close codes sent by Lobster.
object WsCloseCode:
  val PolicyViolation = 1008
  val ServiceRestart  = 1012
  val TryAgainLater   = 1013

/**
 * State of one WebSocket client connection.
 *
 * It owns the frames sent to the client and the resources that remotes attach to the
 * connection (one upstream socket per WebSocket remote). The resources live until the
 * client connection ends.
 */
final class WsSession private (
    slowClientTimeout: FiniteDuration,
    pingInterval: FiniteDuration,
    supervisor: Supervisor[IO],
    outbound: Queue[IO, WebSocketFrame],
    closeFrame: Deferred[IO, WebSocketFrame.Close],
    resources: Ref[IO, Map[Unique.Token, Deferred[IO, Either[Throwable, Any]]]]
):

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
        .map(_.asInstanceOf[A])
    }

  /**
   * Queues a frame for the client. Closes a client that does not read fast enough.
   */
  def send(frame: WebSocketFrame): IO[Unit] =
    outbound
      .offer(frame)
      .timeoutTo(slowClientTimeout, close(WsCloseCode.PolicyViolation, "client too slow"))

  /**
   * Sends a close frame to the client and stops the session. Only the first call has an effect.
   */
  def close(code: Int, reason: String): IO[Unit] =
    IO.fromEither(WebSocketFrame.Close(code, reason)).flatMap(closeFrame.complete).void

  /**
   * Frames to write to the client. The stream ends after the close frame.
   */
  def frames: Stream[IO, WebSocketFrame] =
    Stream
      .fromQueueUnterminated(outbound)
      .merge(Stream.awakeEvery[IO](pingInterval).as(WebSocketFrame.Ping()))
      .interruptWhen(closeFrame.get.as(Either.unit[Throwable])) ++ Stream.eval(closeFrame.get)

object WsSession:

  /**
   * Typed key of a resource attached to a session.
   */
  final class Key[A]:
    private[WsSession] val token = new Unique.Token

  // The ping keeps a client that only receives notifications inside the Ember idle timeout (60 s).
  def make(
      outboundQueueSize: Int = 1024,
      slowClientTimeout: FiniteDuration = 10.seconds,
      pingInterval: FiniteDuration = 30.seconds
  ): Resource[IO, WsSession] =
    for
      supervisor <- Supervisor[IO](await = false)
      outbound   <- Queue.bounded[IO, WebSocketFrame](outboundQueueSize).toResource
      closeFrame <- Deferred[IO, WebSocketFrame.Close].toResource
      resources  <- IO.ref(Map.empty[Unique.Token, Deferred[IO, Either[Throwable, Any]]]).toResource
    yield WsSession(slowClientTimeout, pingInterval, supervisor, outbound, closeFrame, resources)
