// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.*
import cats.effect.std.Mutex
import cats.effect.std.Queue
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Pull
import fs2.Stream
import org.http4s.websocket.WebSocketFrame
import scala.concurrent.duration.*
import scribe.cats.io.*

// RFC 6455 §7.4.1 close codes sent by Lobster.
object WsCloseCode:
  val InternalError  = 1011
  val ServiceRestart = 1012
  val TryAgainLater  = 1013

/**
 * State of one WebSocket client connection.
 *
 * It owns the frames sent to the client and the resources that remotes attach to the
 * connection (one upstream socket per WebSocket remote). The resources live until the
 * client connection ends.
 *
 * Messages are streamed, fragment by fragment, and never held whole. Fragments of two
 * messages must not mix (RFC 6455 §5.4), so a producer writes its whole message while it
 * holds `writing`. It takes `writing` only once its first fragment is ready: a message that
 * still waits for an upstream socket must not block the messages that this socket waits for.
 * All frames go through one synchronous queue, so nothing is buffered here. Pings and the
 * close frame do not take `writing`: control frames can go between two fragments.
 */
final class WsSession private (
    supervisor: Supervisor[IO],
    writing: Mutex[IO],
    outbound: Queue[IO, WebSocketFrame],
    closed: Deferred[IO, Unit],
    written: Ref[IO, Map[RequestID, Deferred[IO, Unit]]],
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
   * Writes one message (its fragments) to the client, and returns when the last one is written.
   * An error before the first fragment goes to the caller. After it, the message is cut, so the
   * client is closed with 1011.
   */
  def send(message: Stream[IO, WebSocketFrame]): IO[Unit] =
    message.pull.uncons
      .flatMap {
        case Some((first, rest)) => Pull.output1(Stream.chunk(first) ++ rest)
        case None                => Pull.done
      }
      .stream
      .flatMap { fragments =>
        Stream.resource(writing.lock) >>
          fragments
            .evalMap(outbound.offer)
            .handleErrorWith(e =>
              Stream.exec(
                warn(s"[WS] message cut: ${e.getMessage}") *> close(WsCloseCode.InternalError, "internal error")
              )
            )
      }
      .compile
      .drain

  /**
   * Runs `deliver`, which gives the response of `id` to its request, then waits until this
   * response is written, at most `timeout`. An upstream reader calls it, so that a response
   * reaches the client before the next messages of the same socket (a subscription ack before
   * its first notification).
   */
  def ordered(id: RequestID, timeout: FiniteDuration)(deliver: IO[Unit]): IO[Unit] =
    Deferred[IO, Unit]
      .flatMap(done => written.update(_ + (id -> done)) *> deliver *> done.get.timeoutTo(timeout, IO.unit))
      .guarantee(written.update(_ - id))

  /**
   * Tells the readers that wait in [[ordered]] that the responses of `ids` are written.
   */
  def markWritten(ids: List[RequestID]): IO[Unit] =
    written.get.flatMap(waiting => ids.traverse_(id => waiting.get(id).traverse_(_.complete(()))))

  /**
   * Sends a close frame to the client, after which the session writes nothing. Only the first
   * call has an effect.
   */
  def close(code: Int, reason: String): IO[Unit] =
    closed
      .complete(())
      .flatMap(first => IO.whenA(first)(IO.fromEither(WebSocketFrame.Close(code, reason)).flatMap(outbound.offer)))

  /**
   * Frames to write to the client. The stream ends after the close frame.
   */
  def frames: Stream[IO, WebSocketFrame] =
    Stream.fromQueueUnterminated(outbound).takeThrough(!_.isInstanceOf[WebSocketFrame.Close])

object WsSession:

  /**
   * Typed key of a resource attached to a session.
   */
  final class Key[A]:
    private[WsSession] val token = new Unique.Token

  // The ping keeps a client that only receives notifications inside the Ember idle timeout (60 s).
  // A client that stops to read is closed by the same timeout on writes.
  def make(pingInterval: FiniteDuration = 30.seconds): Resource[IO, WsSession] =
    for
      supervisor <- Supervisor[IO](await = false)
      writing    <- Mutex[IO].toResource
      outbound   <- Queue.synchronous[IO, WebSocketFrame].toResource
      closed     <- Deferred[IO, Unit].toResource
      written    <- IO.ref(Map.empty[RequestID, Deferred[IO, Unit]]).toResource
      resources  <- IO.ref(Map.empty[Unique.Token, Deferred[IO, Either[Throwable, Any]]]).toResource
      _          <- Stream
        .awakeEvery[IO](pingInterval)
        .evalMap(_ => outbound.offer(WebSocketFrame.Ping()))
        .compile
        .drain
        .background
    yield WsSession(supervisor, writing, outbound, closed, written, resources)
