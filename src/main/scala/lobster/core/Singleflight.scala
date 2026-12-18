// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Resource
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Stream
import java.util.concurrent.ConcurrentHashMap

/**
 * Streaming singleflight coordinator that deduplicates concurrent in-flight requests per `DedupKey`:
 *   - [[run]] claims flights for missing keys, joins already in-flight keys, and launches `produce`
 *     once under the internal `Supervisor` with guaranteed abort cleanup.
 *   - Decoupled from any concrete [[Broadcast]] implementation (e.g. [[ReplayTopic]]).
 */
final class Singleflight[DedupKey, LeaderMeta, StreamItem] private (
    newChannel: IO[Broadcast[StreamItem]],
    supervisor: Supervisor[IO]
):
  import Singleflight.*

  private final case class Flight(meta: LeaderMeta, channel: Broadcast[StreamItem])
  private type Acquired = (
      result: Result[LeaderMeta, StreamItem],
      job: Option[Job[DedupKey, LeaderMeta, StreamItem]]
  )

  private val inFlight = new ConcurrentHashMap[DedupKey, Flight]()

  /**
   * Deduplicates `requests` and launches `produce` once under the internal `Supervisor` for all
   * keys that claimed a fresh job. When using a backpressuring [[Broadcast]], returned streams
   * should be consumed concurrently to avoid blocking on unpulled subscribers.
   */
  def run(requests: List[Request[DedupKey, LeaderMeta]])(
      produce: NonEmptyList[Job[DedupKey, LeaderMeta, StreamItem]] => IO[Unit]
  ): Resource[IO, List[Result[LeaderMeta, StreamItem]]] =
    for
      handedOff <- Deferred[IO, Unit].toResource
      acquired  <- requests
        .traverse(acquireOne(_, handedOff))
        .evalTap(acquired => launchProducer(acquired.flatMap(_.job), handedOff, produce))
    yield acquired.map(_.result)

  private def launchProducer(
      jobs: List[Job[DedupKey, LeaderMeta, StreamItem]],
      handedOff: Deferred[IO, Unit],
      produce: NonEmptyList[Job[DedupKey, LeaderMeta, StreamItem]] => IO[Unit]
  ): IO[Unit] =
    IO.uncancelable { _ =>
      NonEmptyList.fromList(jobs) match
        case None      => handedOff.complete(()).void
        case Some(nel) =>
          val abortAll = nel.traverse_(_.writer.abort.attempt.void)
          supervisor.supervise(IO.defer(produce(nel)).guarantee(abortAll)).void *>
            handedOff.complete(()).void
    }

  private def remove(key: DedupKey, flight: Flight): IO[Unit] =
    IO.delay(inFlight.remove(key, flight)).void

  private def join(flight: Flight): Resource[IO, Acquired] =
    flight.channel.subscribeResource.map {
      case Some(stream) => (Result.Joined(flight.meta, stream), None)
      case None         => (Result.Bypass, None)
    }

  private def acquireOne(
      req: Request[DedupKey, LeaderMeta],
      handedOff: Deferred[IO, Unit]
  ): Resource[IO, Acquired] =
    IO.delay(inFlight.get(req.key)).toResource.flatMap {
      case existing if existing != null => join(existing)
      case _                            =>
        Resource
          .makeFull[IO, Either[Flight, (Broadcast[StreamItem], FlightWriter[StreamItem])]] { poll =>
            poll(newChannel).flatMap { ch =>
              val fresh = Flight(req.meta, ch)
              IO.delay(inFlight.putIfAbsent(req.key, fresh)).flatMap {
                case null => IO.pure(Right((ch, new ChannelWriter(ch, remove(req.key, fresh)))))
                case prev => ch.abort(IO.unit).attempt.as(Left(prev))
              }
            }
          } {
            case Right((_, writer)) =>
              handedOff.tryGet.flatMap {
                case None    => writer.abort.attempt.void
                case Some(_) => IO.unit
              }
            case Left(_) => IO.unit
          }
          .flatMap {
            case Left(prev)          => join(prev)
            case Right((ch, writer)) =>
              ch.subscribeResource.flatMap {
                case Some(stream) =>
                  Resource.pure((Result.Fill(stream), Some(Job(req.key, req.meta, writer))))
                case None =>
                  writer.abort.attempt.as((Result.Bypass, None)).toResource
              }
          }
    }

object Singleflight:

  final case class Request[+DedupKey, +LeaderMeta](key: DedupKey, meta: LeaderMeta)

  final case class Job[+DedupKey, +LeaderMeta, StreamItem](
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
    def complete: IO[Unit]
    def fail(err: Throwable): IO[Unit]
    def abort: IO[Unit]
    def subscribers: Stream[IO, Int]

  private final class ChannelWriter[StreamItem](
      channel: Broadcast[StreamItem],
      onRemove: IO[Unit]
  ) extends FlightWriter[StreamItem]:
    def publish(item: StreamItem): IO[Unit] = channel.publish(item).void
    def evict: IO[Unit]                     = onRemove *> channel.seal
    def complete: IO[Unit]                  = channel.complete(onRemove).guarantee(onRemove)
    def fail(err: Throwable): IO[Unit]      = channel.fail(err, onRemove).guarantee(onRemove)
    def abort: IO[Unit]                     = channel.abort(onRemove).guarantee(onRemove)
    def subscribers: Stream[IO, Int]        = channel.subscribers

  def resource[DedupKey, LeaderMeta, StreamItem](
      newChannel: IO[Broadcast[StreamItem]]
  ): Resource[IO, Singleflight[DedupKey, LeaderMeta, StreamItem]] =
    Supervisor[IO](await = false).map(sup => new Singleflight[DedupKey, LeaderMeta, StreamItem](newChannel, sup))
