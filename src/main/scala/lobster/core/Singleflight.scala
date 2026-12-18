// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

import cats.effect.IO
import cats.effect.Ref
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
  private type Entry = (Result[LeaderMeta, StreamItem], Option[FlightWriter[StreamItem]])

  private val inFlight = new ConcurrentHashMap[DedupKey, Flight]()

  /**
   * Deduplicates `requests` and launches `produce` once under the internal `Supervisor` for all
   * keys that claimed a fresh flight. When using a backpressuring [[Broadcast]], returned streams
   * should be consumed concurrently to avoid blocking on unpulled subscribers.
   */
  def run(requests: List[(DedupKey, LeaderMeta)])(
      produce: List[(DedupKey, LeaderMeta, FlightWriter[StreamItem])] => IO[Unit]
  ): Resource[IO, List[Result[LeaderMeta, StreamItem]]] =
    for
      pendingRef <- Resource.eval(Ref.of[IO, List[FlightWriter[StreamItem]]](Nil))
      _          <- Resource.make(IO.unit)(_ => pendingRef.getAndSet(Nil).flatMap(_.traverse_(_.abort.attempt.void)))
      entries    <- requests.traverse { case (k, m) => acquireOne(k, m, pendingRef).map(e => (k, m, e)) }
      claimed = entries.collect { case (k, m, (_, Some(w))) => (k, m, w) }
      _ <- Resource.eval(
        if claimed.isEmpty then pendingRef.set(Nil)
        else
          IO.uncancelable { _ =>
            val writers = claimed.map(_._3)
            supervisor.supervise(IO.defer(produce(claimed)).guarantee(writers.traverse_(_.abort.attempt.void))).void *>
              pendingRef.set(Nil)
          }
      )
    yield entries.map(_._3._1)

  private def remove(key: DedupKey, flight: Flight): IO[Unit] =
    IO.delay(inFlight.remove(key, flight)).void

  private def join(flight: Flight): Resource[IO, Entry] =
    flight.channel.subscribeResource.map {
      case Some(stream) => (Result.Joined(flight.meta, stream), None)
      case None         => (Result.Bypass, None)
    }

  private def acquireOne(
      key: DedupKey,
      meta: LeaderMeta,
      pendingRef: Ref[IO, List[FlightWriter[StreamItem]]]
  ): Resource[IO, Entry] =
    Resource.eval(IO.delay(inFlight.get(key))).flatMap {
      case existing if existing != null => join(existing)
      case _                            =>
        Resource
          .eval(IO.uncancelable { poll =>
            poll(newChannel).flatMap { ch =>
              val fresh = Flight(meta, ch)
              IO.delay(inFlight.putIfAbsent(key, fresh)).flatMap {
                case null =>
                  val writer = new ChannelWriter(ch, remove(key, fresh))
                  pendingRef.update(writer :: _).as(Right((ch, writer)))
                case prev =>
                  ch.abort(IO.unit).attempt.as(Left(prev))
              }
            }
          })
          .flatMap {
            case Left(prev)          => join(prev)
            case Right((ch, writer)) =>
              ch.subscribeResource.flatMap {
                case Some(stream) => Resource.pure((Result.Fill(stream), Some(writer)))
                case None         => Resource.eval(writer.abort.as((Result.Bypass, None)))
              }
          }
    }

object Singleflight:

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
