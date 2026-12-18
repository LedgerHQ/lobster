// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.Resource.ExitCase
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Stream
import java.io.IOException
import java.util.concurrent.ConcurrentHashMap

/**
 * Streaming singleflight coordinator that deduplicates concurrent in-flight requests per `DedupKey`
 * and bridges cleanly to an external backing store (e.g. Caffeine) with zero gap:
 *   - Writes persist to the backing store *before* evicting the key from `inFlight`.
 *   - Reservations re-check the backing store *after* inserting into `inFlight`, waking any
 *     concurrent follower that joined the reservation during the race window.
 *   - Unstarted reservations unwind cleanly on cancellation or sibling failure.
 *   - [[launch]] atomically supervises a producer with guaranteed abort cleanup and hands off
 *     managed writers so their reservation finalizers no longer unwind them.
 *
 * Depends only on the [[Broadcast]] abstraction (DIP), allowing callers to plug in replayable
 * channels ([[ReplayTopic]] for HTTP/RPC) or live channels (e.g. for WebSocket subscriptions).
 *
 * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_hash.c#L429 Varnish HSH_Lookup]]
 */
final class Singleflight[DedupKey, LeaderMeta, CachedValue, StreamItem] private (
    readBacking: DedupKey => IO[Option[CachedValue]],
    newChannel: IO[Broadcast[StreamItem]],
    supervisor: Supervisor[IO]
):
  import Singleflight.*

  private val inFlight = new ConcurrentHashMap[DedupKey, Flight[LeaderMeta, StreamItem]]()

  def lookup(key: DedupKey): IO[Option[CachedValue]] = readBacking(key)

  /**
   * Supervises `program` with guaranteed idempotent `abort` on every writer, then marks managed
   * writers as handed off so their reservation `Resource` finalizers no longer unwind them.
   */
  def launch(writers: List[FlightWriter[StreamItem]])(program: IO[Unit]): IO[Unit] =
    IO.uncancelable { _ =>
      supervisor.supervise(program.guarantee(writers.traverse_(_.abort.attempt.void))).void *>
        writers.traverse_ {
          case m: ManagedWriter[?] => m.markStarted
          case _                   => IO.unit
        }
    }

  private def remove(key: DedupKey, flight: Flight[LeaderMeta, StreamItem]): IO[Unit] =
    IO.delay(inFlight.remove(key, flight)).void

  /**
   * Reserves `key` or joins an existing in-flight [[Broadcast]] inside a `Resource`.
   * If a backing-store hit is observed after reserving `key`, `onBackingHit` converts the stored
   * value into items to wake any follower that joined during `readBacking`.
   */
  def reserve(
      key: DedupKey,
      meta: LeaderMeta,
      onBackingHit: (CachedValue, LeaderMeta) => Option[List[StreamItem]]
  ): Resource[IO, Lease[LeaderMeta, CachedValue, StreamItem]] =
    def joinExisting(
        existing: Flight[LeaderMeta, StreamItem]
    ): Resource[IO, Lease[LeaderMeta, CachedValue, StreamItem]] =
      existing.channel.subscribeResource.flatMap {
        case Some(stream) => Resource.pure(Lease.Joined(existing.meta, stream))
        case None         =>
          Resource.eval(readBacking(key)).map {
            case Some(v) => Lease.Hit(v)
            case None    => Lease.Bypass()
          }
      }

    def wakeFromBacking(
        flight: Flight[LeaderMeta, StreamItem],
        v: CachedValue,
        rem: IO[Unit]
    ): IO[Lease[LeaderMeta, CachedValue, StreamItem]] =
      onBackingHit(v, flight.meta) match
        case Some(items) =>
          (items.traverse_(flight.channel.publish) *> flight.channel.complete(rem)).as(Lease.Hit(v))
        case None =>
          flight.channel.fail(new IOException("cached entry could not be replayed"), rem).as(Lease.Bypass())

    Resource.eval(IO.delay(inFlight.get(key))).flatMap {
      case null =>
        Resource
          .makeCase(
            for
              channel   <- newChannel
              handedOff <- Ref.of[IO, Boolean](false)
            yield PendingFlight(Flight(meta, channel), handedOff)
          ) { case (PendingFlight(fresh, handedOff), exit) =>
            handedOff.get.flatMap { started =>
              if started then IO.unit
              else
                val rem = remove(key, fresh)
                exit match
                  case ExitCase.Errored(err) => fresh.channel.fail(err, rem)
                  case _                     => fresh.channel.abort(rem)
            }
          }
          .flatMap { case PendingFlight(fresh, handedOff) =>
            val rem = remove(key, fresh)
            // Subscribe before publishing to `inFlight` so `channel.subscribers` is >= 1 while
            // `readBacking` runs and a canceling follower cannot drop it to 0 prematurely.
            fresh.channel.subscribeResource.flatMap {
              case None         => Resource.pure(Lease.Bypass())
              case Some(stream) =>
                Resource.eval(IO.delay(inFlight.putIfAbsent(key, fresh))).flatMap {
                  case null =>
                    Resource.eval(readBacking(key)).flatMap {
                      case Some(v) =>
                        Resource.eval(wakeFromBacking(fresh, v, rem) <* handedOff.set(true))
                      case None =>
                        Resource.pure(Lease.Fill(stream, new ManagedWriter(fresh.channel, rem, handedOff)))
                    }
                  case prev =>
                    Resource.eval(handedOff.set(true)) *> joinExisting(prev)
                }
            }
          }
      case existing =>
        joinExisting(existing)
    }

object Singleflight:

  private final case class Flight[LeaderMeta, StreamItem](meta: LeaderMeta, channel: Broadcast[StreamItem])
  private final case class PendingFlight[LeaderMeta, StreamItem](
      flight: Flight[LeaderMeta, StreamItem],
      handedOff: Ref[IO, Boolean]
  )

  enum Lease[+LeaderMeta, +CachedValue, StreamItem]:
    case Hit[CachedValue, StreamItem](value: CachedValue) extends Lease[Nothing, CachedValue, StreamItem]
    case Joined[LeaderMeta, StreamItem](meta: LeaderMeta, stream: Stream[IO, StreamItem])
        extends Lease[LeaderMeta, Nothing, StreamItem]
    case Fill[StreamItem](stream: Stream[IO, StreamItem], writer: FlightWriter[StreamItem])
        extends Lease[Nothing, Nothing, StreamItem]
    case Bypass[StreamItem]() extends Lease[Nothing, Nothing, StreamItem]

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

  object FlightWriter:
    /**
     * Wraps a standalone [[Broadcast]] as a [[FlightWriter]] with an optional eviction hook.
     */
    def fromBroadcast[StreamItem](
        channel: Broadcast[StreamItem],
        onEvict: IO[Unit] = IO.unit
    ): FlightWriter[StreamItem] =
      new FlightWriter[StreamItem]:
        def publish(item: StreamItem): IO[Unit] = channel.publish(item).void
        def evict: IO[Unit]                     = onEvict
        def evictAndStopReplay: IO[Unit]        = onEvict *> stopReplayIfSupported(channel)
        def complete: IO[Unit]                  = channel.complete(onEvict)
        def fail(err: Throwable): IO[Unit]      = channel.fail(err, onEvict)
        def abort: IO[Unit]                     = channel.abort(onEvict)
        def subscribers: Stream[IO, Int]        = channel.subscribers

  private final class ManagedWriter[StreamItem](
      channel: Broadcast[StreamItem],
      onRemove: IO[Unit],
      handedOff: Ref[IO, Boolean]
  ) extends FlightWriter[StreamItem]:
    def publish(item: StreamItem): IO[Unit] = channel.publish(item).void
    def evict: IO[Unit]                     = onRemove
    def evictAndStopReplay: IO[Unit]        = onRemove *> stopReplayIfSupported(channel)
    def complete: IO[Unit]                  = channel.complete(onRemove)
    def fail(err: Throwable): IO[Unit]      = channel.fail(err, onRemove)
    def abort: IO[Unit]                     = channel.abort(onRemove)
    def subscribers: Stream[IO, Int]        = channel.subscribers
    private[core] def markStarted: IO[Unit] = handedOff.set(true)

  def resource[DedupKey, LeaderMeta, CachedValue, StreamItem](
      readBacking: DedupKey => IO[Option[CachedValue]],
      newChannel: IO[Broadcast[StreamItem]]
  ): Resource[IO, Singleflight[DedupKey, LeaderMeta, CachedValue, StreamItem]] =
    Supervisor[IO](await = false).map(sup =>
      new Singleflight[DedupKey, LeaderMeta, CachedValue, StreamItem](readBacking, newChannel, sup)
    )
