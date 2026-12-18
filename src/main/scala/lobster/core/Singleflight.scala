// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Stream
import java.util.concurrent.ConcurrentHashMap

/**
 * Streaming singleflight coordinator that deduplicates concurrent in-flight requests per `DedupKey`
 * and bridges cleanly to an external backing store (e.g. Caffeine) with zero gap:
 *   - Each key is coordinated by a single monotonic `Deferred[IO, FlightState]` (`Cached` |
 *     `Streaming` | `Aborted`).
 *   - A [[Broadcast]] channel is created only after `readBacking` confirms a miss; backing hits
 *     deliver the stored reference directly to both leader and waiting followers.
 *   - [[run]] deduplicates single or batched requests and launches the supervised producer atomically.
 *
 * Depends only on [[Broadcast]] (DIP), allowing replayable ([[ReplayTopic]]) or live channels.
 *
 * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_hash.c#L429 Varnish HSH_Lookup]]
 */
final class Singleflight[DedupKey, LeaderMeta, CachedValue, StreamItem] private (
    readBacking: DedupKey => IO[Option[CachedValue]],
    newChannel: IO[Broadcast[StreamItem]],
    supervisor: Supervisor[IO]
):
  import Singleflight.*

  private type FlightPromise = Deferred[IO, FlightState[LeaderMeta, CachedValue, StreamItem]]
  private type Entry         = (Result[LeaderMeta, CachedValue, StreamItem], Option[FlightWriter[StreamItem]])

  private val inFlight = new ConcurrentHashMap[DedupKey, FlightPromise]()

  def lookup(key: DedupKey): IO[Option[CachedValue]] = readBacking(key)

  /**
   * Deduplicates `requests` and launches `produce` once under the internal `Supervisor` for all
   * keys that require a fresh upstream fetch. When using a backpressuring [[Broadcast]], returned
   * streams should be consumed concurrently to avoid blocking on unpulled subscribers.
   */
  def run[Req](requests: List[Req])(
      keyOf: Req => DedupKey,
      metaOf: Req => LeaderMeta
  )(
      produce: List[(Req, FlightWriter[StreamItem])] => IO[Unit]
  ): Resource[IO, List[(Req, Result[LeaderMeta, CachedValue, StreamItem])]] =
    for
      pendingRef <- Resource.eval(Ref.of[IO, List[FlightWriter[StreamItem]]](Nil))
      _          <- Resource.make(IO.unit)(_ => pendingRef.getAndSet(Nil).flatMap(_.traverse_(_.abort.attempt.void)))
      entries    <- requests.traverse(req => acquireOne(keyOf(req), metaOf(req), pendingRef).tupleLeft(req))
      claimed = entries.collect { case (req, (_, Some(w))) => (req, w) }
      _ <- Resource.eval(
        if claimed.isEmpty then pendingRef.set(Nil)
        else
          IO.uncancelable { _ =>
            val writers = claimed.map(_._2)
            supervisor.supervise(IO.defer(produce(claimed)).guarantee(writers.traverse_(_.abort.attempt.void))).void *>
              pendingRef.set(Nil)
          }
      )
    yield entries.map { case (req, (res, _)) => (req, res) }

  private def remove(key: DedupKey, flight: FlightPromise): IO[Unit] =
    IO.delay(inFlight.remove(key, flight)).void

  private def fallbackFromBacking(key: DedupKey): Resource[IO, Entry] =
    Resource.eval(readBacking(key)).map(opt => (opt.fold(Result.Bypass)(Result.Hit(_)), None))

  private def joinFlight(key: DedupKey, flight: FlightPromise): Resource[IO, Entry] =
    Resource.eval(flight.get).flatMap {
      case FlightState.Cached(v)                => Resource.pure((Result.Hit(v), None))
      case FlightState.Streaming(leaderMeta, c) =>
        c.subscribeResource.flatMap {
          case Some(stream) => Resource.pure((Result.Joined(leaderMeta, stream), None))
          case None         => fallbackFromBacking(key)
        }
      case FlightState.Aborted() => fallbackFromBacking(key)
    }

  private def acquireOne(
      key: DedupKey,
      meta: LeaderMeta,
      pendingRef: Ref[IO, List[FlightWriter[StreamItem]]]
  ): Resource[IO, Entry] =
    Resource.eval(IO.delay(inFlight.get(key))).flatMap {
      case existing if existing != null => joinFlight(key, existing)
      case _                            =>
        for
          flight <- Resource.eval(Deferred[IO, FlightState[LeaderMeta, CachedValue, StreamItem]])
          prev   <- Resource.make(IO.delay(inFlight.putIfAbsent(key, flight))) {
            case null =>
              flight.tryGet.flatMap {
                case None => remove(key, flight) *> flight.complete(FlightState.Aborted()).void
                case _    => IO.unit
              }
            case _ => IO.unit
          }
          entry <-
            if prev != null then joinFlight(key, prev)
            else fillFlight(key, meta, flight, pendingRef)
        yield entry
    }

  private def fillFlight(
      key: DedupKey,
      meta: LeaderMeta,
      flight: FlightPromise,
      pendingRef: Ref[IO, List[FlightWriter[StreamItem]]]
  ): Resource[IO, Entry] =
    val evict = remove(key, flight)
    Resource.eval(readBacking(key)).flatMap {
      case Some(v) =>
        Resource.eval(IO.uncancelable(_ => evict *> flight.complete(FlightState.Cached(v))).as((Result.Hit(v), None)))
      case None =>
        for
          (channel, writer) <- Resource.eval(IO.uncancelable { poll =>
            poll(newChannel).flatMap { ch =>
              val w = new ChannelWriter(ch, evict)
              pendingRef.update(w :: _).as((ch, w))
            }
          })
          sub   <- channel.subscribeResource
          entry <- Resource.eval(sub match
            case None =>
              IO.uncancelable(_ => writer.abort *> flight.complete(FlightState.Aborted())).as((Result.Bypass, None))
            case Some(stream) =>
              IO.uncancelable(_ => flight.complete(FlightState.Streaming(meta, channel)))
                .as((Result.Fill(stream), Some(writer))))
        yield entry
    }

object Singleflight:

  private enum FlightState[+LeaderMeta, +CachedValue, StreamItem]:
    case Cached[CachedValue, StreamItem](value: CachedValue) extends FlightState[Nothing, CachedValue, StreamItem]
    case Streaming[LeaderMeta, StreamItem](meta: LeaderMeta, channel: Broadcast[StreamItem])
        extends FlightState[LeaderMeta, Nothing, StreamItem]
    case Aborted[StreamItem]() extends FlightState[Nothing, Nothing, StreamItem]

  enum Result[+LeaderMeta, +CachedValue, +StreamItem]:
    case Hit(value: CachedValue)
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

  def resource[DedupKey, LeaderMeta, CachedValue, StreamItem](
      readBacking: DedupKey => IO[Option[CachedValue]],
      newChannel: IO[Broadcast[StreamItem]]
  ): Resource[IO, Singleflight[DedupKey, LeaderMeta, CachedValue, StreamItem]] =
    Supervisor[IO](await = false).map(sup =>
      new Singleflight[DedupKey, LeaderMeta, CachedValue, StreamItem](readBacking, newChannel, sup)
    )
