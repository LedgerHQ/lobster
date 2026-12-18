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
 *   - Each key is coordinated by a single monotonic `Deferred[IO, FlightState]` that transitions
 *     once to `Cached(value)` | `Streaming(meta, channel)` | `Aborted`.
 *   - A [[Broadcast]] channel is created only after `readBacking` confirms a miss; backing hits
 *     deliver the stored reference directly to both leader and waiting followers.
 *   - [[run]] / [[runOne]] deduplicates requests and launches the supervised producer in one atomic
 *     step—no two-phase reserve/launch protocol, no leaked writers.
 *   - Writes persist to the backing store *before* evicting the key from `inFlight`.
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
   * Deduplicates `requests` and launches `produce` once under the internal `Supervisor` for all
   * keys that require a fresh upstream fetch.
   */
  def run[Req](
      requests: List[Req]
  )(
      keyOf: Req => DedupKey,
      metaOf: Req => LeaderMeta
  )(
      produce: List[(Req, FlightWriter[StreamItem])] => IO[Unit]
  ): Resource[IO, List[(Req, Result[LeaderMeta, CachedValue, StreamItem])]] =
    Resource.eval(Ref.of[IO, List[FlightWriter[StreamItem]]](Nil)).flatMap { pendingRef =>
      val cleanupGuard =
        Resource.make(IO.unit)(_ => pendingRef.getAndSet(Nil).flatMap(_.traverse_(_.abort.attempt.void)))

      cleanupGuard *>
        requests.traverse(req => acquireOne(keyOf(req), metaOf(req), pendingRef).tupleLeft(req)).evalMap { entries =>
          val claimed = entries.collect { case (req, Claimed.Fill(_, writer)) => (req, writer) }
          val results: List[(Req, Result[LeaderMeta, CachedValue, StreamItem])] = entries.map {
            case (req, Claimed.Hit(v))       => (req, Result.Hit(v))
            case (req, Claimed.Joined(m, s)) => (req, Result.Joined(m, s))
            case (req, Claimed.Fill(s, _))   => (req, Result.Fill(s))
            case (req, Claimed.Bypass())     => (req, Result.Bypass)
          }
          if claimed.isEmpty then IO.pure(results)
          else
            IO.uncancelable { _ =>
              val writers = claimed.map(_._2)
              supervisor.supervise(produce(claimed).guarantee(writers.traverse_(_.abort.attempt.void))).void *>
                pendingRef.set(Nil)
            }.as(results)
        }
    }

  /**
   * Single-key convenience over [[run]].
   */
  def runOne(key: DedupKey, meta: LeaderMeta)(
      produce: FlightWriter[StreamItem] => IO[Unit]
  ): Resource[IO, Result[LeaderMeta, CachedValue, StreamItem]] =
    run(List((key, meta)))(_._1, _._2)(claimed => claimed.headOption.traverse_((_, w) => produce(w)))
      .map(_.head._2)

  private def remove(key: DedupKey, flight: FlightPromise): IO[Unit] =
    IO.delay(inFlight.remove(key, flight)).void

  private def fallbackFromBacking(key: DedupKey): Resource[IO, Claimed[LeaderMeta, CachedValue, StreamItem]] =
    Resource.eval(readBacking(key)).map {
      case Some(v) => Claimed.Hit(v)
      case None    => Claimed.Bypass()
    }

  private def joinFlight(
      key: DedupKey,
      flight: FlightPromise
  ): Resource[IO, Claimed[LeaderMeta, CachedValue, StreamItem]] =
    Resource.eval(flight.get).flatMap {
      case FlightState.Cached(v)                => Resource.pure(Claimed.Hit(v))
      case FlightState.Streaming(leaderMeta, c) =>
        c.subscribeResource.flatMap {
          case Some(stream) => Resource.pure(Claimed.Joined(leaderMeta, stream))
          case None         => fallbackFromBacking(key)
        }
      case FlightState.Aborted() =>
        fallbackFromBacking(key)
    }

  private def acquireOne(
      key: DedupKey,
      meta: LeaderMeta,
      pendingRef: Ref[IO, List[FlightWriter[StreamItem]]]
  ): Resource[IO, Claimed[LeaderMeta, CachedValue, StreamItem]] =
    Resource.eval(IO.delay(inFlight.get(key))).flatMap {
      case null =>
        Resource.eval(Deferred[IO, FlightState[LeaderMeta, CachedValue, StreamItem]]).flatMap { flight =>
          Resource
            .make(IO.delay(inFlight.putIfAbsent(key, flight))) {
              case null =>
                flight.tryGet.flatMap {
                  case None    => remove(key, flight) *> flight.complete(FlightState.Aborted()).void
                  case Some(_) => IO.unit
                }
              case _ => IO.unit
            }
            .flatMap {
              case null =>
                val evict = remove(key, flight)
                Resource.eval(readBacking(key)).flatMap {
                  case Some(v) =>
                    Resource.eval(
                      IO.uncancelable(_ => evict *> flight.complete(FlightState.Cached(v))).as(Claimed.Hit(v))
                    )
                  case None =>
                    Resource
                      .eval(
                        IO.uncancelable { _ =>
                          newChannel.flatMap { channel =>
                            val writer = new ChannelWriter(channel, evict)
                            pendingRef.update(writer :: _).as((channel, writer))
                          }
                        }
                      )
                      .flatMap { case (channel, writer) =>
                        channel.subscribeResource.flatMap {
                          case None =>
                            Resource.eval(
                              IO.uncancelable(_ => writer.abort *> flight.complete(FlightState.Aborted()))
                                .as(Claimed.Bypass())
                            )
                          case Some(stream) =>
                            Resource.eval(
                              IO.uncancelable(_ => flight.complete(FlightState.Streaming(meta, channel)))
                                .as(Claimed.Fill(stream, writer))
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

  private enum Claimed[+LeaderMeta, +CachedValue, StreamItem]:
    case Hit[CachedValue, StreamItem](value: CachedValue) extends Claimed[Nothing, CachedValue, StreamItem]
    case Joined[LeaderMeta, StreamItem](meta: LeaderMeta, stream: Stream[IO, StreamItem])
        extends Claimed[LeaderMeta, Nothing, StreamItem]
    case Fill[StreamItem](stream: Stream[IO, StreamItem], writer: FlightWriter[StreamItem])
        extends Claimed[Nothing, Nothing, StreamItem]
    case Bypass[StreamItem]() extends Claimed[Nothing, Nothing, StreamItem]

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
