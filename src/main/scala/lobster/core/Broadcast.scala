// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

import cats.effect.IO
import cats.effect.Resource
import fs2.Stream

/**
 * Single-producer, multi-consumer streaming broadcast channel.
 *
 * Implementations choose late-subscriber delivery semantics:
 *   - [[ReplayTopic]] replays from item 0 for finite HTTP/RPC responses.
 *   - A live topic for infinite WebSocket subscriptions delivers only subsequent events.
 */
trait Broadcast[A]:

  /**
   * Emits the active subscriber count immediately and whenever it changes.
   */
  def subscribers: Stream[IO, Int]

  /**
   * Publishes `a` to current (and, if replayable, future) subscribers. Returns `false` if closed.
   */
  def publish(a: A): IO[Boolean]

  /**
   * Releases any retained replay history for future late subscribers without affecting
   * already-attached subscribers. No-op for non-replayable implementations.
   */
  def stopReplay: IO[Unit] = IO.unit

  /**
   * Completes the channel, running `onClose` at most once before subscribers observe EOF.
   */
  def complete(onClose: IO[Unit]): IO[Unit]

  /**
   * Fails the channel with `err`, running `onClose` at most once before subscribers observe it.
   */
  def fail(err: Throwable, onClose: IO[Unit]): IO[Unit]

  /**
   * Aborts the channel with an upstream interruption error, running `onClose` at most once.
   */
  def abort(onClose: IO[Unit]): IO[Unit]

  /**
   * Subscribes to this channel as a `Resource`. Returns `None` if the channel is already closed
   * or no longer accepts late subscribers.
   */
  def subscribeResource: Resource[IO, Option[Stream[IO, A]]]
