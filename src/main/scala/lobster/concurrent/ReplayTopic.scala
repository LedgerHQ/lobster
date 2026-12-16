// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.concurrent

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import fs2.Pull
import fs2.Stream
import fs2.concurrent.SignallingRef
import java.io.IOException

/**
 * Single-producer, multi-consumer replayable broadcast backed by a linked chain of [[Deferred]]
 * nodes and a single [[SignallingRef]].
 *
 * Subscribers joining mid-stream traverse the chain from its head and seamlessly transition to
 * live delivery without gaps, duplicates, or per-subscriber queues. Producers can interrupt
 * automatically when [[subscribers]] drops to 0, and call [[stopReplay]] to release the chain
 * head once no new late subscribers are expected (e.g. after exceeding a replay size threshold).
 */
final class ReplayTopic[A] private (
    private val state: SignallingRef[IO, ReplayTopic.State[A]]
):
  import ReplayTopic.*

  def subscribers: Stream[IO, Int] = state.discrete.map(_.subs).changes

  def publish(a: A): IO[Boolean] =
    IO.uncancelable { _ =>
      Deferred[IO, Step[A]].flatMap { next =>
        state
          .modify { st =>
            st.tail match
              case Some(cur) => (st.copy(tail = Some(next)), Some(cur))
              case None      => (st, None)
          }
          .flatMap {
            case Some(cur) => cur.complete(Step.Cons(a, next)).as(true)
            case None      => IO.pure(false)
          }
      }
    }

  /**
   * Drops the replay head for future late subscribers so chunks already consumed by all attached
   * subscribers can be garbage-collected. Already-attached subscribers continue receiving live
   * items uninterrupted.
   */
  def stopReplay: IO[Unit] =
    state.update(st => if st.head.isDefined then st.copy(head = None) else st)

  def complete(onClose: IO[Unit] = IO.unit): IO[Unit] =
    closeWith(Step.Done(), clearHead = false, onClose)

  def fail(err: Throwable, onClose: IO[Unit] = IO.unit): IO[Unit] =
    closeWith(Step.Failed(err), clearHead = false, onClose)

  def abort(onClose: IO[Unit] = IO.unit): IO[Unit] =
    closeWith(Step.Aborted(), clearHead = true, onClose)

  private def closeWith(step: Step[A], clearHead: Boolean, onClose: IO[Unit]): IO[Unit] =
    IO.uncancelable { _ =>
      state
        .modify { st =>
          st.tail match
            case Some(cur) =>
              val nextHead = if clearHead then None else st.head
              (st.copy(head = nextHead, tail = None), Some(cur))
            case None => (st, None)
        }
        .flatMap {
          case Some(cur) => onClose.guarantee(cur.complete(step).void)
          case None      => IO.unit
        }
    }

  /**
   * Atomically snapshots the chain head and increments the active subscriber count.
   *
   * Returns `None` without incrementing [[subscribers]] if this topic was already aborted or
   * replay was stopped via [[stopReplay]].
   *
   * Uses an advancing per-subscriber cursor so neither the [[Resource]] finalizer nor the
   * returned [[Stream]] retains the initial chain head after items are consumed.
   */
  def subscribeResource: Resource[IO, Option[Stream[IO, A]]] =
    Resource.apply(
      state
        .modify { st =>
          st.head match
            case Some(start) => (st.copy(subs = st.subs + 1), Some(start))
            case None        => (st, None)
        }
        .flatMap {
          case Some(start) =>
            Ref.of[IO, Option[Deferred[IO, Step[A]]]](Some(start)).map { cursor =>
              val release = cursor.set(None) *> state.update(st => st.copy(subs = st.subs - 1))
              (Some(streamFrom(cursor)), release)
            }
          case None =>
            IO.pure((None, IO.unit))
        }
    )

  private def streamFrom(cursor: Ref[IO, Option[Deferred[IO, Step[A]]]]): Stream[IO, A] =
    def loop: Pull[IO, A, Unit] =
      Pull.eval(cursor.get).flatMap {
        case None       => Pull.done
        case Some(node) =>
          Pull.eval(node.get).flatMap {
            case Step.Cons(a, next) =>
              Pull.eval(cursor.set(Some(next))) >> Pull.output1(a) >> loop
            case Step.Done() =>
              Pull.eval(cursor.set(None)) >> Pull.done
            case Step.Failed(err) =>
              Pull.eval(cursor.set(None)) >> Pull.raiseError[IO](err)
            case Step.Aborted() =>
              Pull.eval(cursor.set(None)) >> Pull.raiseError[IO](new IOException("upstream producer aborted"))
          }
      }
    loop.stream

object ReplayTopic:

  private enum Step[A]:
    case Cons(value: A, next: Deferred[IO, Step[A]])
    case Done[A]()                   extends Step[A]
    case Failed[A](error: Throwable) extends Step[A]
    case Aborted[A]()                extends Step[A]

  private final case class State[A](
      head: Option[Deferred[IO, Step[A]]],
      tail: Option[Deferred[IO, Step[A]]],
      subs: Int
  )

  def create[A]: IO[ReplayTopic[A]] =
    for
      head  <- Deferred[IO, Step[A]]
      state <- SignallingRef[IO].of(State[A](head = Some(head), tail = Some(head), subs = 0))
    yield new ReplayTopic[A](state)
