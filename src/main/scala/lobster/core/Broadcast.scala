// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Resource
import fs2.Stream
import java.util.concurrent.atomic.AtomicReference

/**
 * Single-producer, multi-consumer streaming broadcast channel.
 *
 * Terminal transitions ([[complete]], [[fail]], [[abort]]) are enforced to be mutually exclusive
 * and idempotent by this trait: at most one call invokes [[close]], and concurrent callers await
 * completion of that winning transition before returning.
 */
trait Broadcast[A]:

  private val closeState = new AtomicReference[Deferred[IO, Unit]](null)

  /**
   * Emits the active subscriber count immediately and whenever it changes.
   */
  def subscribers: Stream[IO, Int]

  /**
   * Publishes `a` to subscribers. Returns `false` if the channel is already closed.
   */
  def publish(a: A): IO[Boolean]

  /**
   * Terminal transition hook invoked at most once across [[complete]], [[fail]], and [[abort]].
   */
  protected def close(reason: Broadcast.CloseReason, onClose: IO[Unit]): IO[Unit]

  /**
   * Completes the channel, running `onClose` at most once before subscribers observe EOF.
   */
  final def complete(onClose: IO[Unit] = IO.unit): IO[Unit] =
    closeOnce(Broadcast.CloseReason.Complete, onClose)

  /**
   * Fails the channel with `err`, running `onClose` at most once before subscribers observe it.
   */
  final def fail(err: Throwable, onClose: IO[Unit] = IO.unit): IO[Unit] =
    closeOnce(Broadcast.CloseReason.Fail(err), onClose)

  /**
   * Aborts the channel with an upstream interruption error, running `onClose` at most once.
   */
  final def abort(onClose: IO[Unit] = IO.unit): IO[Unit] =
    closeOnce(Broadcast.CloseReason.Abort, onClose)

  private def closeOnce(reason: Broadcast.CloseReason, onClose: IO[Unit]): IO[Unit] =
    IO.uncancelable { poll =>
      Deferred[IO, Unit].flatMap { done =>
        IO.delay(closeState.compareAndSet(null, done)).flatMap {
          case true  => close(reason, onClose).guarantee(done.complete(()).void)
          case false => poll(closeState.get().get)
        }
      }
    }

  /**
   * Stops accepting new subscribers without affecting already-attached subscribers. Implementations
   * that retain history for late subscribers may release it once sealed.
   */
  def seal: IO[Unit]

  /**
   * Subscribes to this channel as a `Resource`. Returns `None` if the channel is already closed or
   * sealed.
   */
  def subscribeResource: Resource[IO, Option[Stream[IO, A]]]

object Broadcast:

  enum CloseReason:
    case Complete
    case Fail(err: Throwable)
    case Abort
