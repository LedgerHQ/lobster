// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.*
import cats.effect.std.Mutex
import cats.effect.std.Queue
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
 * The frames written to one WebSocket client.
 *
 * Messages are streamed, fragment by fragment, and never held whole. Fragments of two
 * messages must not mix (RFC 6455 §5.4), so a producer writes its whole message while it
 * holds `writing`. It takes `writing` only once its first fragment is ready: a message that
 * still waits for an upstream socket must not block the messages that this socket waits for.
 * All frames go through one synchronous queue, so nothing is buffered here. Pings and the
 * close frame do not take `writing`: control frames can go between two fragments.
 */
final class WsOutput private (writing: Mutex[IO], outbound: Queue[IO, WebSocketFrame], closed: Deferred[IO, Int]):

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
   * Sends a close frame to the client, after which nothing is written. Only the first call has an effect.
   */
  def close(code: Int, reason: String): IO[Unit] =
    closed
      .complete(code)
      .flatMap(first => IO.whenA(first)(IO.fromEither(WebSocketFrame.Close(code, reason)).flatMap(outbound.offer)))

  /**
   * The close code that Lobster sent, if it closed the client.
   */
  def closeCode: IO[Option[Int]] = closed.tryGet

  /**
   * Frames to write to the client. The stream ends after the close frame.
   */
  def frames: Stream[IO, WebSocketFrame] =
    Stream.fromQueueUnterminated(outbound).takeThrough(!_.isInstanceOf[WebSocketFrame.Close])

object WsOutput:

  // The ping keeps a client that only receives notifications inside the Ember idle timeout (60 s).
  // A client that stops to read is closed by the same timeout on writes.
  def make(pingInterval: FiniteDuration): Resource[IO, WsOutput] =
    for
      writing  <- Mutex[IO].toResource
      outbound <- Queue.synchronous[IO, WebSocketFrame].toResource
      closed   <- Deferred[IO, Int].toResource
      _        <- Stream
        .awakeEvery[IO](pingInterval)
        .evalMap(_ => outbound.offer(WebSocketFrame.Ping()))
        .compile
        .drain
        .background
    yield WsOutput(writing, outbound, closed)
