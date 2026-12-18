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
 *   - Each key is coordinated by a single monotonic `Deferred[IO, Outcome]` gate that transitions
 *     once to `Hit(value)` | `Live(meta, channel)` | `Aborted`.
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

  private type Gate = Deferred[IO, Outcome[LeaderMeta, CachedValue, StreamItem]]

  private val inFlight = new ConcurrentHashMap[DedupKey, Gate]()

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

  private def remove(key: DedupKey, gate: Gate): IO[Unit] =
    IO.delay(inFlight.remove(key, gate)).void

  private def fallbackFromBacking(key: DedupKey): Resource[IO, Lease[LeaderMeta, CachedValue, StreamItem]] =
    Resource.eval(readBacking(key)).map {
      case Some(v) => Lease.Hit(v)
      case None    => Lease.Bypass()
    }

  private def joinGate(key: DedupKey, gate: Gate): Resource[IO, Lease[LeaderMeta, CachedValue, StreamItem]] =
    Resource.eval(gate.get).flatMap {
      case Outcome.Hit(v)                 => Resource.pure(Lease.Hit(v))
      case Outcome.Live(leaderMeta, chan) =>
        chan.subscribeResource.flatMap {
          case Some(stream) => Resource.pure(Lease.Joined(leaderMeta, stream))
          case None         => fallbackFromBacking(key)
        }
      case Outcome.Aborted() =>
        fallbackFromBacking(key)
    }

  /**
   * Reserves `key` or joins an existing in-flight gate inside a `Resource`.
   */
  def reserve(
      key: DedupKey,
      meta: LeaderMeta
  ): Resource[IO, Lease[LeaderMeta, CachedValue, StreamItem]] =
    Resource.eval(IO.delay(inFlight.get(key))).flatMap {
      case null =>
        Resource.eval(Deferred[IO, Outcome[LeaderMeta, CachedValue, StreamItem]]).flatMap { gate =>
          Resource
            .makeCase(IO.delay(inFlight.putIfAbsent(key, gate))) {
              case (null, _) =>
                gate.tryGet.flatMap {
                  case None    => remove(key, gate) *> gate.complete(Outcome.Aborted()).void
                  case Some(_) => IO.unit
                }
              case (_, _) => IO.unit
            }
            .flatMap {
              case null =>
                val rem = remove(key, gate)
                Resource.eval(readBacking(key)).flatMap {
                  case Some(v) =>
                    Resource.eval(IO.uncancelable(_ => rem *> gate.complete(Outcome.Hit(v))).as(Lease.Hit(v)))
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
                              IO.uncancelable(_ => rem *> gate.complete(Outcome.Aborted())).as(Lease.Bypass())
                            )
                          case Some(stream) =>
                            Resource.eval(
                              IO.uncancelable(_ => gate.complete(Outcome.Live(meta, channel)))
                                .as(Lease.Fill(stream, new ManagedWriter(channel, rem, handedOff)))
                            )
                        }
                      }
                }
              case prev =>
                joinGate(key, prev)
            }
        }
      case existing =>
        joinGate(key, existing)
    }

object Singleflight:

  private enum Outcome[+LeaderMeta, +CachedValue, StreamItem]:
    case Hit[CachedValue, StreamItem](value: CachedValue) extends Outcome[Nothing, CachedValue, StreamItem]
    case Live[LeaderMeta, StreamItem](meta: LeaderMeta, channel: Broadcast[StreamItem])
        extends Outcome[LeaderMeta, Nothing, StreamItem]
    case Aborted[StreamItem]() extends Outcome[Nothing, Nothing, StreamItem]

  private final case class PendingChannel[StreamItem](
      channel: Broadcast[StreamItem],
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
