// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.Resource.ExitCase
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Stream
import java.util.concurrent.ConcurrentHashMap

/**
 * Streaming singleflight coordinator that deduplicates concurrent in-flight requests per `DedupKey`
 * and bridges cleanly to an external backing store (e.g. Caffeine) with zero gap:
 *   - Each key is coordinated by a single monotonic `Deferred[IO, FlightState]` that transitions
 *     once to `Cached(value)` | `Streaming(meta, channel)` | `Aborted`.
 *   - A [[Broadcast]] channel is created only after `readBacking` confirms a miss; backing hits
 *     deliver the stored reference directly to both leader and waiting followers.
 *   - Writes persist to the backing store *before* evicting the key from `inFlight`.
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

  private type FlightPromise = Deferred[IO, FlightState[LeaderMeta, CachedValue, StreamItem]]

  private val inFlight = new ConcurrentHashMap[DedupKey, FlightPromise]()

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

  private def remove(key: DedupKey, flight: FlightPromise): IO[Unit] =
    IO.delay(inFlight.remove(key, flight)).void

  private def fallbackFromBacking(key: DedupKey): Resource[IO, Result[LeaderMeta, CachedValue, StreamItem]] =
    Resource.eval(readBacking(key)).map {
      case Some(v) => Result.Hit(v)
      case None    => Result.Bypass()
    }

  private def joinFlight(
      key: DedupKey,
      flight: FlightPromise
  ): Resource[IO, Result[LeaderMeta, CachedValue, StreamItem]] =
    Resource.eval(flight.get).flatMap {
      case FlightState.Cached(v)                => Resource.pure(Result.Hit(v))
      case FlightState.Streaming(leaderMeta, c) =>
        c.subscribeResource.flatMap {
          case Some(stream) => Resource.pure(Result.Joined(leaderMeta, stream))
          case None         => fallbackFromBacking(key)
        }
      case FlightState.Aborted() =>
        fallbackFromBacking(key)
    }

  /**
   * Reserves `key` or joins an existing in-flight request inside a `Resource`.
   */
  def reserve(
      key: DedupKey,
      meta: LeaderMeta
  ): Resource[IO, Result[LeaderMeta, CachedValue, StreamItem]] =
    Resource.eval(IO.delay(inFlight.get(key))).flatMap {
      case null =>
        Resource.eval(Deferred[IO, FlightState[LeaderMeta, CachedValue, StreamItem]]).flatMap { flight =>
          Resource
            .makeCase(IO.delay(inFlight.putIfAbsent(key, flight))) {
              case (null, _) =>
                flight.tryGet.flatMap {
                  case None    => remove(key, flight) *> flight.complete(FlightState.Aborted()).void
                  case Some(_) => IO.unit
                }
              case (_, _) => IO.unit
            }
            .flatMap {
              case null =>
                val rem = remove(key, flight)
                Resource.eval(readBacking(key)).flatMap {
                  case Some(v) =>
                    Resource.eval(IO.uncancelable(_ => rem *> flight.complete(FlightState.Cached(v))).as(Result.Hit(v)))
                  case None =>
                    Resource
                      .makeCase(
                        for
                          channel   <- newChannel
                          handedOff <- Ref.of[IO, Boolean](false)
                        yield PendingChannel(channel, handedOff)
                      ) { case (PendingChannel(channel, handedOff), exit) =>
                        handedOff.get.flatMap { started =>
                          if started then IO.unit
                          else
                            exit match
                              case ExitCase.Errored(err) => channel.fail(err, rem)
                              case _                     => channel.abort(rem)
                        }
                      }
                      .flatMap { case PendingChannel(channel, handedOff) =>
                        channel.subscribeResource.flatMap {
                          case None =>
                            Resource.eval(
                              IO.uncancelable(_ => rem *> flight.complete(FlightState.Aborted())).as(Result.Bypass())
                            )
                          case Some(stream) =>
                            Resource.eval(
                              IO.uncancelable(_ => flight.complete(FlightState.Streaming(meta, channel)))
                                .as(Result.Fill(stream, new ManagedWriter(channel, rem, handedOff)))
                            )
                        }
                      }
                }
              case prev =>
                joinFlight(key, prev)
            }
        }
      case existing =>
        joinFlight(key, existing)
    }

object Singleflight:

  private enum FlightState[+LeaderMeta, +CachedValue, StreamItem]:
    case Cached[CachedValue, StreamItem](value: CachedValue) extends FlightState[Nothing, CachedValue, StreamItem]
    case Streaming[LeaderMeta, StreamItem](meta: LeaderMeta, channel: Broadcast[StreamItem])
        extends FlightState[LeaderMeta, Nothing, StreamItem]
    case Aborted[StreamItem]() extends FlightState[Nothing, Nothing, StreamItem]

  private final case class PendingChannel[StreamItem](
      channel: Broadcast[StreamItem],
      handedOff: Ref[IO, Boolean]
  )

  enum Result[+LeaderMeta, +CachedValue, StreamItem]:
    case Hit[CachedValue, StreamItem](value: CachedValue) extends Result[Nothing, CachedValue, StreamItem]
    case Joined[LeaderMeta, StreamItem](meta: LeaderMeta, stream: Stream[IO, StreamItem])
        extends Result[LeaderMeta, Nothing, StreamItem]
    case Fill[StreamItem](stream: Stream[IO, StreamItem], writer: FlightWriter[StreamItem])
        extends Result[Nothing, Nothing, StreamItem]
    case Bypass[StreamItem]() extends Result[Nothing, Nothing, StreamItem]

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
