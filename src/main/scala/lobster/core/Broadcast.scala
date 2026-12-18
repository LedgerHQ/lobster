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
 * Terminal methods (`complete`, `fail`, `abort`) must be mutually exclusive and idempotent: at most
 * one terminal transition takes effect (running `onClose` once), and any subsequent terminal call
 * is a no-op.
 */
trait Broadcast[A]:

  /**
   * Emits the active subscriber count immediately and whenever it changes.
   */
  def subscribers: Stream[IO, Int]

  /**
   * Publishes `a` to subscribers. Returns `false` if the channel is already closed.
   */
  def publish(a: A): IO[Boolean]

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

/**
 * A [[Broadcast]] that retains published items for late subscribers and supports releasing that
 * replay history once no new late subscribers are expected.
 */
trait ReplayableBroadcast[A] extends Broadcast[A]:

  /**
   * Releases retained replay history for future late subscribers without affecting already-attached
   * subscribers.
   */
  def stopReplay: IO[Unit]
