// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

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
 * nodes.
 *
 * Subscribers joining mid-stream traverse the chain from its head and seamlessly transition to
 * live delivery without gaps, duplicates, or per-subscriber queues. Producers can interrupt
 * automatically when [[subscribers]] drops to 0, and call [[stopReplay]] to release the chain
 * head once no new late subscribers are expected (e.g. after exceeding a replay size threshold).
 */
final class ReplayTopic[A] private (
    private val state: Ref[IO, ReplayTopic.State[A]],
    private val subs: SignallingRef[IO, Int]
) extends ReplayableBroadcast[A]:
  import ReplayTopic.*

  /**
   * Emits the current active subscriber count immediately (starting at `0`) and whenever it
   * changes. When wiring `.interruptWhen(topic.subscribers.map(_ == 0))`, attach the initial
   * subscriber before starting the producer (or drop the initial `0` with `.dropWhile(_ == 0)`).
   */
  def subscribers: Stream[IO, Int] = subs.discrete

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

  /**
   * Transitions the topic to completed. `onClose` runs at most once, uncancelably, before
   * subscribers observe completion, and must not wait for subscribers to drain.
   */
  def complete(onClose: IO[Unit] = IO.unit): IO[Unit] =
    closeWith(Step.Done(), clearHead = false, onClose)

  /**
   * Transitions the topic to failed with `err`. `onClose` runs at most once, uncancelably, before
   * subscribers observe the error, and must not wait for subscribers to drain.
   */
  def fail(err: Throwable, onClose: IO[Unit] = IO.unit): IO[Unit] =
    closeWith(Step.Failed(err), clearHead = false, onClose)

  /**
   * Aborts the topic and drops the replay head. `onClose` runs at most once, uncancelably, before
   * active subscribers observe an [[IOException]], and must not wait for subscribers to drain.
   */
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
   * Snapshots the chain head and increments [[subscribers]] for the lifetime of the [[Resource]].
   *
   * Returns `None` without incrementing [[subscribers]] if this topic was already aborted or
   * replay was stopped via [[stopReplay]].
   *
   * The returned [[Stream]] is single-use and backed by an advancing cursor so neither the
   * [[Resource]] finalizer nor the stream retains the initial chain head after items are consumed.
   */
  def subscribeResource: Resource[IO, Option[Stream[IO, A]]] =
    Resource.apply(
      state.get.flatMap { st =>
        st.head match
          case Some(start) =>
            for
              _      <- subs.update(_ + 1)
              cursor <- Ref.of[IO, Option[Deferred[IO, Step[A]]]](Some(start))
              release = cursor.set(None) *> subs.update(_ - 1)
            yield (Some(streamFrom(cursor)), release)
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
              Pull
                .eval(
                  cursor.modify {
                    case Some(_) => (Some(next), true)
                    case None    => (None, false)
                  }
                )
                .flatMap {
                  case true  => Pull.output1(a) >> loop
                  case false => Pull.done
                }
            case Step.Done() =>
              Pull.eval(cursor.set(None)) >> Pull.done
            case Step.Failed(err) =>
              Pull.eval(cursor.set(None)) >> Pull.raiseError[IO](err)
            case Step.Aborted() =>
              Pull.eval(cursor.set(None)) >> Pull.raiseError[IO](new IOException("upstream producer aborted"))
          }
      }
    loop.stream.onFinalize(cursor.set(None))

object ReplayTopic:

  private enum Step[A]:
    case Cons(value: A, next: Deferred[IO, Step[A]])
    case Done[A]()                   extends Step[A]
    case Failed[A](error: Throwable) extends Step[A]
    case Aborted[A]()                extends Step[A]

  private final case class State[A](
      head: Option[Deferred[IO, Step[A]]],
      tail: Option[Deferred[IO, Step[A]]]
  )

  def create[A]: IO[ReplayTopic[A]] =
    for
      head  <- Deferred[IO, Step[A]]
      state <- Ref.of[IO, State[A]](State[A](head = Some(head), tail = Some(head)))
      subs  <- SignallingRef[IO].of(0)
    yield new ReplayTopic[A](state, subs)
