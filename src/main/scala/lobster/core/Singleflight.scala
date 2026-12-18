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
  private final case class Acquired(
      result: Result[LeaderMeta, StreamItem],
      miss: Option[Miss[DedupKey, LeaderMeta, StreamItem]] = None
  )

  private val inFlight = new ConcurrentHashMap[DedupKey, Flight]()

  /**
   * Deduplicates `requests` and launches `produce` once under the internal `Supervisor` for all
   * keys that claimed a fresh flight. When using a backpressuring [[Broadcast]], returned streams
   * should be consumed concurrently to avoid blocking on unpulled subscribers.
   */
  def run(requests: List[Request[DedupKey, LeaderMeta]])(
      produce: List[Miss[DedupKey, LeaderMeta, StreamItem]] => IO[Unit]
  ): Resource[IO, List[Result[LeaderMeta, StreamItem]]] =
    for
      pending  <- Resource.eval(Ref.of[IO, List[FlightWriter[StreamItem]]](Nil))
      _        <- Resource.make(IO.unit)(_ => pending.getAndSet(Nil).flatMap(_.traverse_(_.abort.attempt.void)))
      acquired <- requests.traverse(acquireOne(_, pending))
      _        <- Resource.eval(startProducer(acquired.flatMap(_.miss), pending, produce))
    yield acquired.map(_.result)

  private def startProducer(
      misses: List[Miss[DedupKey, LeaderMeta, StreamItem]],
      pending: Ref[IO, List[FlightWriter[StreamItem]]],
      produce: List[Miss[DedupKey, LeaderMeta, StreamItem]] => IO[Unit]
  ): IO[Unit] =
    if misses.isEmpty then pending.set(Nil)
    else
      val abortAll = misses.traverse_(_.writer.abort.attempt.void)
      IO.uncancelable { _ =>
        supervisor.supervise(IO.defer(produce(misses)).guarantee(abortAll)).void *>
          pending.set(Nil)
      }

  private def remove(key: DedupKey, flight: Flight): IO[Unit] =
    IO.delay(inFlight.remove(key, flight)).void

  private def join(flight: Flight): Resource[IO, Acquired] =
    flight.channel.subscribeResource.map {
      case Some(stream) => Acquired(Result.Joined(flight.meta, stream))
      case None         => Acquired(Result.Bypass)
    }

  private def acquireOne(
      req: Request[DedupKey, LeaderMeta],
      pending: Ref[IO, List[FlightWriter[StreamItem]]]
  ): Resource[IO, Acquired] =
    Resource.eval(IO.delay(inFlight.get(req.key))).flatMap {
      case existing if existing != null => join(existing)
      case _                            =>
        Resource
          .eval(IO.uncancelable { poll =>
            poll(newChannel).flatMap { ch =>
              val fresh = Flight(req.meta, ch)
              IO.delay(inFlight.putIfAbsent(req.key, fresh)).flatMap {
                case null =>
                  val writer = new ChannelWriter(ch, remove(req.key, fresh))
                  pending.update(writer :: _).as(Right((ch, writer)))
                case prev =>
                  ch.abort(IO.unit).attempt.as(Left(prev))
              }
            }
          })
          .flatMap {
            case Left(prev)          => join(prev)
            case Right((ch, writer)) =>
              ch.subscribeResource.flatMap {
                case Some(stream) =>
                  Resource.pure(Acquired(Result.Fill(stream), Some(Miss(req.key, req.meta, writer))))
                case None =>
                  Resource.eval(writer.abort.as(Acquired(Result.Bypass)))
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
