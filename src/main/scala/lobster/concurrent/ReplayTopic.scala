// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.concurrent

import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import fs2.Stream
import fs2.concurrent.Topic
import java.io.IOException

/**
 * Single-producer, multi-consumer replayable broadcast built on [[fs2.concurrent.Topic]].
 *
 * Subscribers joining mid-stream replay all previously published items from index 0 and
 * seamlessly transition to live delivery without gaps or duplicates. Producers can interrupt
 * automatically when [[subscribers]] drops to 0, and call [[stopReplay]] to release buffered
 * items once no new late subscribers are expected (e.g. after evicting an oversized flight).
 */
final class ReplayTopic[A] private (
    private val topic: Topic[IO, ReplayTopic.Indexed[A]],
    private val state: Ref[IO, ReplayTopic.State[A]]
):
  import ReplayTopic.*

  def subscribers: Stream[IO, Int] = topic.subscribers

  def publish(a: A): IO[Boolean] =
    IO.uncancelable { _ =>
      state
        .modify { st =>
          st.outcome match
            case Outcome.Open =>
              val idx       = st.nextIdx
              val nextItems = if st.retain then st.items :+ a else Vector.empty
              (st.copy(items = nextItems, nextIdx = idx + 1), Some(idx))
            case _ => (st, None)
        }
        .flatMap {
          case Some(idx) => topic.publish1(Indexed(idx, a)).map(_.isRight)
          case None      => IO.pure(false)
        }
    }

  /**
   * Stops retaining published items for future late subscribers and releases the replay buffer.
   * Already-attached subscribers continue receiving live items uninterrupted.
   */
  def stopReplay: IO[Unit] =
    state.update(st => if st.retain then st.copy(items = Vector.empty, retain = false) else st)

  def complete(onClose: IO[Unit] = IO.unit): IO[Unit] =
    closeWith(Outcome.Done, clearItems = false, onClose)

  def fail(err: Throwable, onClose: IO[Unit] = IO.unit): IO[Unit] =
    closeWith(Outcome.Failed(err), clearItems = false, onClose)

  def abort(onClose: IO[Unit] = IO.unit): IO[Unit] =
    closeWith(Outcome.Aborted, clearItems = true, onClose)

  private def closeWith(outcome: Outcome, clearItems: Boolean, onClose: IO[Unit]): IO[Unit] =
    IO.uncancelable { _ =>
      state
        .modify { st =>
          st.outcome match
            case Outcome.Open =>
              val nextItems = if clearItems || !st.retain then Vector.empty else st.items
              (st.copy(items = nextItems, outcome = outcome), true)
            case _ => (st, false)
        }
        .flatMap { transitioned =>
          if transitioned then onClose.guarantee(topic.close.void)
          else IO.unit
        }
    }

  /**
   * Registers a subscriber in the underlying [[Topic]] before snapshotting already-published items,
   * guaranteeing zero gaps and zero duplicates between replay and live tail.
   *
   * Returns `None` if this topic was already aborted or replay was stopped via [[stopReplay]].
   */
  def subscribeResource: Resource[IO, Option[Stream[IO, A]]] =
    topic.subscribeAwaitUnbounded.evalMap { live =>
      state.get.map { snap =>
        if snap.outcome == Outcome.Aborted || !snap.retain then None
        else
          val replay = Stream.emits(snap.items)
          val tail   = live.collect { case Indexed(idx, a) if idx >= snap.items.size => a }
          val finish = Stream.eval(state.get).flatMap { end =>
            end.outcome match
              case Outcome.Failed(err) => Stream.raiseError[IO](err)
              case Outcome.Aborted     => Stream.raiseError[IO](new IOException("upstream producer aborted"))
              case _                   => Stream.empty
          }
          Some(replay ++ tail ++ finish)
      }
    }

object ReplayTopic:

  private enum Outcome:
    case Open
    case Done
    case Failed(error: Throwable)
    case Aborted

  private final case class Indexed[A](index: Int, value: A)

  private final case class State[A](items: Vector[A], nextIdx: Int, retain: Boolean, outcome: Outcome)

  def create[A]: IO[ReplayTopic[A]] =
    for
      topic <- Topic[IO, Indexed[A]]
      state <- Ref.of[IO, State[A]](State(Vector.empty, nextIdx = 0, retain = true, Outcome.Open))
    yield new ReplayTopic[A](topic, state)
