// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

import cats.effect.IO
import cats.effect.Poll
import cats.effect.Resource
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Stream
import java.util.concurrent.ConcurrentHashMap

/**
 * Streaming singleflight coordinator that deduplicates concurrent in-flight requests per `DedupKey`:
 *   - [[run]] claims flights for missing keys, joins already in-flight keys, and launches `produce`
 *     once under the internal `Supervisor` with guaranteed abort cleanup.
 *   - Completely decoupled from any backing cache and from [[ReplayTopic]] (depends only on
 *     [[Broadcast]]).
 */
final class Singleflight[DedupKey, LeaderMeta, StreamItem] private (
    newChannel: IO[Broadcast[StreamItem]],
    supervisor: Supervisor[IO]
):
  import Singleflight.*

  private final case class Flight(meta: LeaderMeta, channel: Broadcast[StreamItem])
  private final case class Slot(
      result: Result[LeaderMeta, StreamItem],
      releaseSub: IO[Unit],
      miss: Option[Miss[DedupKey, LeaderMeta, StreamItem]] = None
  ):
    def rollback: IO[Unit] =
      miss.traverse_(_.writer.abort.attempt.void) *> releaseSub.attempt.void

  private val inFlight = new ConcurrentHashMap[DedupKey, Flight]()

  /**
   * Deduplicates `requests` and launches `produce` once under the internal `Supervisor` for all
   * keys that claimed a fresh flight. When using a backpressuring [[Broadcast]], returned streams
   * should be consumed concurrently to avoid blocking on unpulled subscribers.
   */
  def run(requests: List[Request[DedupKey, LeaderMeta]])(
      produce: List[Miss[DedupKey, LeaderMeta, StreamItem]] => IO[Unit]
  ): Resource[IO, List[Result[LeaderMeta, StreamItem]]] =
    Resource
      .makeFull[IO, List[Slot]] { poll =>
        for
          slots <- acquireAll(poll, requests)
          _     <- launchProducer(slots.flatMap(_.miss), produce).onError(_ => slots.traverse_(_.rollback))
        yield slots
      }(_.traverse_(_.releaseSub))
      .map(_.map(_.result))

  private def launchProducer(
      misses: List[Miss[DedupKey, LeaderMeta, StreamItem]],
      produce: List[Miss[DedupKey, LeaderMeta, StreamItem]] => IO[Unit]
  ): IO[Unit] =
    if misses.isEmpty then IO.unit
    else
      val abortAll = misses.traverse_(_.writer.abort.attempt.void)
      supervisor.supervise(IO.defer(produce(misses)).guarantee(abortAll)).void

  private def acquireAll(
      poll: Poll[IO],
      requests: List[Request[DedupKey, LeaderMeta]]
  ): IO[List[Slot]] =
    def loop(rem: List[Request[DedupKey, LeaderMeta]], acc: List[Slot]): IO[List[Slot]] =
      rem match
        case Nil          => IO.pure(acc.reverse)
        case head :: tail =>
          poll(acquireOne(head))
            .onCancel(acc.traverse_(_.rollback))
            .onError(_ => acc.traverse_(_.rollback))
            .flatMap(slot => loop(tail, slot :: acc))
    loop(requests, Nil)

  private def remove(key: DedupKey, flight: Flight): IO[Unit] =
    IO.delay(inFlight.remove(key, flight)).void

  private def join(flight: Flight): IO[Slot] =
    flight.channel.subscribeResource.allocated.flatMap {
      case (Some(stream), release) => IO.pure(Slot(Result.Joined(flight.meta, stream), release))
      case (None, release)         => release.as(Slot(Result.Bypass, IO.unit))
    }

  private def acquireOne(req: Request[DedupKey, LeaderMeta]): IO[Slot] =
    IO.delay(inFlight.get(req.key)).flatMap {
      case existing if existing != null => join(existing)
      case _                            =>
        IO.uncancelable { poll =>
          poll(newChannel).flatMap { ch =>
            val fresh = Flight(req.meta, ch)
            IO.delay(inFlight.putIfAbsent(req.key, fresh)).flatMap {
              case null =>
                val writer = new ChannelWriter(ch, remove(req.key, fresh))
                ch.subscribeResource.allocated
                  .onError(_ => writer.abort.attempt.void)
                  .flatMap {
                    case (Some(stream), release) =>
                      IO.pure(Slot(Result.Fill(stream), release, Some(Miss(req.key, req.meta, writer))))
                    case (None, release) =>
                      (writer.abort.attempt *> release.attempt).as(Slot(Result.Bypass, IO.unit))
                  }
              case prev =>
                ch.abort(IO.unit).attempt *> poll(join(prev))
            }
          }
        }
    }

object Singleflight:

  final case class Request[+DedupKey, +LeaderMeta](key: DedupKey, meta: LeaderMeta)

  final case class Miss[+DedupKey, +LeaderMeta, StreamItem](
      key: DedupKey,
      meta: LeaderMeta,
      writer: FlightWriter[StreamItem]
  )

  enum Result[+LeaderMeta, +StreamItem]:
    case Joined(meta: LeaderMeta, stream: Stream[IO, StreamItem])
    case Fill(stream: Stream[IO, StreamItem])
    case Bypass

  trait FlightWriter[StreamItem]:
    def publish(item: StreamItem): IO[Unit]
    def evict: IO[Unit]
    def evictAndStopReplay: IO[Unit]
    def complete: IO[Unit]
    def fail(err: Throwable): IO[Unit]
    def abort: IO[Unit]
    def subscribers: Stream[IO, Int]

  private def stopReplayIfSupported(channel: Broadcast[?]): IO[Unit] =
    channel match
      case rb: ReplayableBroadcast[?] => rb.stopReplay
      case _                          => IO.unit

  private final class ChannelWriter[StreamItem](
      channel: Broadcast[StreamItem],
      onRemove: IO[Unit]
  ) extends FlightWriter[StreamItem]:
    def publish(item: StreamItem): IO[Unit] = channel.publish(item).void
    def evict: IO[Unit]                     = onRemove
    def evictAndStopReplay: IO[Unit]        = onRemove *> stopReplayIfSupported(channel)
    def complete: IO[Unit]                  = channel.complete(onRemove)
    def fail(err: Throwable): IO[Unit]      = channel.fail(err, onRemove)
    def abort: IO[Unit]                     = channel.abort(onRemove)
    def subscribers: Stream[IO, Int]        = channel.subscribers

  def resource[DedupKey, LeaderMeta, StreamItem](
      newChannel: IO[Broadcast[StreamItem]]
  ): Resource[IO, Singleflight[DedupKey, LeaderMeta, StreamItem]] =
    Supervisor[IO](await = false).map(sup => new Singleflight[DedupKey, LeaderMeta, StreamItem](newChannel, sup))
