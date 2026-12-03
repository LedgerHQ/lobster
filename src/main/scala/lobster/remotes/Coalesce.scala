// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Ref
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import fs2.concurrent.Channel
import io.circe.Json
import java.io.IOException
import java.util.concurrent.ConcurrentHashMap
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Counter
import org.typelevel.otel4s.metrics.Meter

final case class CoalesceInstruments(joined: Counter[IO, Long]):
  def recordJoined(method: RpcMethod, remoteName: Attribute[String]): IO[Unit] =
    joined.inc(remoteName, Attribute("method", method.value))

object CoalesceInstruments:
  def init(meter: Meter[IO]): IO[CoalesceInstruments] =
    meter
      .counter[Long]("lobster_remote_coalesce_joined_number")
      .withDescription("Number of JSON-RPC requests deduplicated by joining an identical in-flight upstream call")
      .withUnit("{request}")
      .create
      .map(CoalesceInstruments(_))

  val noop: CoalesceInstruments = CoalesceInstruments(Counter.noop[IO, Long])

/**
 * Deduplicates identical in-flight single HTTP JSON-RPC requests (singleflight) with pure
 * streaming fan-out and zero full-response accumulation.
 *
 * While the leader waits for the first chunk from `inner` (TTFB), concurrent callers with the
 * same `(method, params, metadata)` attach a bounded `Channel` to the in-flight entry. As soon as
 * the first chunk arrives from upstream, the flight atomically transitions from `Open` to
 * `Streaming` (and the key is removed from `inFlight`, so subsequent calls hit upstream — no
 * caching):
 *   - 0 followers: pure passthrough (zero copies, zero channels, zero buffering).
 *   - N followers: each `Header`, `Body`, and `BodyEnd` chunk is fanned out live to all attached
 *     followers; `Body` chunks pass through zero-copy, and each follower's `id` is spliced into
 *     `Header` (when `id` precedes `result`, e.g. EVM) or `BodyEnd` (when `id` follows `result`,
 *     e.g. Solana).
 *
 * Safety invariants:
 *   - Bracketed lifecycle (`Stream.bracket`) with a single `Ref[IO, FlightState]`: leader
 *     cancellation or failure before the first chunk wakes all followers with
 *     `FollowerMsg.Fallback` so they run `inner` independently; mid-stream leader failure aborts
 *     followers cleanly without emitting invalid JSON.
 *   - Slow-follower isolation: non-blocking `trySend` closes any follower whose bounded buffer
 *     fills up, so a slow client never stalls the leader or other followers.
 *   - Batches (`Shape.Multiple`) and WebSocket requests (`Transport.Ws`) pass through untouched.
 */
class Coalesce(
    inner: Remote,
    inFlight: ConcurrentHashMap[Coalesce.Key, Coalesce.Flight],
    name: String,
    instruments: CoalesceInstruments = CoalesceInstruments.noop
) extends Remote:

  import Coalesce.*

  private val nameAttribute = Attribute("remote.name", name)

  private def keyFor(wr: WireRequest, metadata: Map[String, String]): Key =
    Key(wr.method.value, wr.params, metadata)

  private def sendAndClose(followers: List[Follower], msg: FollowerMsg): IO[Unit] =
    followers.traverse_(f => f.channel.trySend(msg) *> f.channel.close.void)

  private def broadcast(followers: List[Follower], frame: ResponseFrame): IO[Unit] =
    val msg = FollowerMsg.Frames(Chunk.singleton(frame), isLast = false)
    followers.traverse_ { f =>
      f.channel.trySend(msg).flatMap {
        case Right(true) => IO.unit
        case _           => f.channel.close.void
      }
    }

  /**
   * Atomically removes `flight` from `inFlight` and transitions `Open(fs)` to `Streaming(fs)` (or
   * `Closed` if `fs` is empty), so there is no cancellation window between closing registration
   * and tracking active followers for finalizer cleanup.
   */
  private def startStreaming(key: Key, flight: Flight): IO[List[Follower]] =
    IO.uncancelable { _ =>
      IO.delay(inFlight.remove(key, flight)) *>
        flight.state.modify {
          case FlightState.Open(Nil)       => (FlightState.Closed, Nil)
          case FlightState.Open(followers) =>
            val ordered = followers.reverse
            (FlightState.Streaming(ordered), ordered)
          case other => (other, Nil)
        }
    }

  private def interceptLeader(key: Key, flight: Flight): Pipe[IO, ResponseFrame, ResponseFrame] =

    def finishStreaming(followers: List[Follower], msg: FollowerMsg): IO[Unit] =
      sendAndClose(followers, msg) *> flight.state.set(FlightState.Closed)

    def fanOutFrame(
        frame: ResponseFrame,
        followers: List[(Follower, Option[IDContext])],
        headerIdSpliced: Boolean,
        offset: Int
    ): IO[(List[(Follower, Option[IDContext])], Boolean, Int, Boolean)] =
      frame match
        case ResponseFrame.Header(h, Some(ctx)) if ctx.from >= 0 && ctx.to <= h.size =>
          followers
            .traverse { (f, _) =>
              val (patched, fCtx) = ResponseFrame.spliceId(h, ctx.from, ctx.to, f.id)
              val msg = FollowerMsg.Frames(Chunk.singleton(ResponseFrame.Header(patched, Some(fCtx))), isLast = false)
              f.channel.trySend(msg).flatMap {
                case Right(true) => IO.pure((f, Some(fCtx)))
                case _           => f.channel.close.as((f, Some(fCtx)))
              }
            }
            .map(updated => (updated, true, h.size, false))

        case h: ResponseFrame.Header =>
          broadcast(followers.map(_._1), h).as((followers, false, h.chunk.size, false))

        case b: ResponseFrame.Body =>
          broadcast(followers.map(_._1), b).as((followers, headerIdSpliced, offset + b.chunk.size, false))

        case ResponseFrame.BodyEnd(e, idOpt, meta) =>
          val sendEnd =
            if headerIdSpliced then
              followers.traverse_ { (f, fCtx) =>
                val msg = FollowerMsg.Frames(Chunk.singleton(ResponseFrame.BodyEnd(e, fCtx, meta)), isLast = true)
                f.channel.trySend(msg) *> f.channel.close.void
              }
            else
              idOpt match
                case Some(ctx) =>
                  val localFrom = ctx.from - offset
                  val localTo   = ctx.to - offset
                  if localFrom >= 0 && localTo <= e.size then
                    followers.traverse_ { (f, _) =>
                      val (patched, localCtx) = ResponseFrame.spliceId(e, localFrom, localTo, f.id)
                      val fullCtx             = IDContext(f.id, ctx.from, ctx.from + (localCtx.to - localCtx.from))
                      val msg                 = FollowerMsg.Frames(
                        Chunk.singleton(ResponseFrame.BodyEnd(patched, Some(fullCtx), meta)),
                        isLast = true
                      )
                      f.channel.trySend(msg) *> f.channel.close.void
                    }
                  else sendAndClose(followers.map(_._1), FollowerMsg.Aborted)
                case None =>
                  sendAndClose(followers.map(_._1), FollowerMsg.Aborted)
          (sendEnd *> flight.state.set(FlightState.Closed)).as((Nil, headerIdSpliced, offset + e.size, true))

        case _ =>
          val msg = if offset == 0 then FollowerMsg.Fallback else FollowerMsg.Aborted
          finishStreaming(followers.map(_._1), msg).as((Nil, headerIdSpliced, offset, true))

    def fanOutChunk(
        chunk: Chunk[ResponseFrame],
        followers: List[(Follower, Option[IDContext])],
        headerIdSpliced: Boolean,
        offset: Int
    ): IO[(List[(Follower, Option[IDContext])], Boolean, Int, Boolean)] =
      // Fast-path: complete single-chunk response (Header + BodyEnd in the same chunk).
      if offset == 0 && chunk.size == 2 then
        (chunk(0), chunk(1)) match
          case (ResponseFrame.Header(h, _), ResponseFrame.BodyEnd(e, Some(ctx), meta)) =>
            val full = (h ++ e).toArray
            val send = followers.traverse_ { (f, _) =>
              val frames = ResponseFrame.withId(full, (ctx.from, ctx.to), f.id, meta)
              f.channel.trySend(FollowerMsg.Frames(frames, isLast = true)) *> f.channel.close.void
            }
            (send *> flight.state.set(FlightState.Closed)).as((Nil, true, full.length, true))
          case _ =>
            fanOutStep(chunk, 0, followers, headerIdSpliced, offset)
      else fanOutStep(chunk, 0, followers, headerIdSpliced, offset)

    def fanOutStep(
        chunk: Chunk[ResponseFrame],
        idx: Int,
        followers: List[(Follower, Option[IDContext])],
        headerIdSpliced: Boolean,
        offset: Int
    ): IO[(List[(Follower, Option[IDContext])], Boolean, Int, Boolean)] =
      if idx >= chunk.size || followers.isEmpty then IO.pure((followers, headerIdSpliced, offset, followers.isEmpty))
      else
        fanOutFrame(chunk(idx), followers, headerIdSpliced, offset).flatMap { (nextF, nextSpliced, nextOff, done) =>
          if done then IO.pure((Nil, nextSpliced, nextOff, true))
          else fanOutStep(chunk, idx + 1, nextF, nextSpliced, nextOff)
        }

    def streamWithFollowers(
        s: Stream[IO, ResponseFrame],
        followers: List[(Follower, Option[IDContext])],
        headerIdSpliced: Boolean,
        offset: Int
    ): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty =>
          streamWithFollowers(rest, followers, headerIdSpliced, offset)
        case Some((chunk, rest)) =>
          Pull.eval(fanOutChunk(chunk, followers, headerIdSpliced, offset)).flatMap {
            case (nextF, nextSpliced, nextOff, done) =>
              if done then Pull.output(chunk) >> rest.pull.echo
              else Pull.output(chunk) >> streamWithFollowers(rest, nextF, nextSpliced, nextOff)
          }
        case None =>
          Pull.done

    def awaitFirstChunk(s: Stream[IO, ResponseFrame]): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty =>
          awaitFirstChunk(rest)
        case Some((chunk, rest)) =>
          Pull
            .eval(startStreaming(key, flight))
            .flatMap:
              case Nil =>
                // Zero followers joined: pure passthrough, zero overhead.
                Pull.output(chunk) >> rest.pull.echo
              case followers =>
                Pull.eval(fanOutChunk(chunk, followers.map(_ -> None), false, 0)).flatMap {
                  case (nextF, nextSpliced, nextOff, done) =>
                    if done then Pull.output(chunk) >> rest.pull.echo
                    else Pull.output(chunk) >> streamWithFollowers(rest, nextF, nextSpliced, nextOff)
                }
        case None =>
          Pull.done

    s => awaitFirstChunk(s).stream

  private def followChannel(follower: Follower, req: RPCRequest): Stream[IO, ResponseFrame] =
    def go(s: Stream[IO, FollowerMsg], receivedAny: Boolean): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons1.flatMap:
        case Some((FollowerMsg.Frames(chunk, isLast), rest)) =>
          val record =
            if !receivedAny then Pull.eval(instruments.recordJoined(follower.method, nameAttribute)) else Pull.done
          val next = if isLast then Pull.done else go(rest, receivedAny = true)
          record >> Pull.output(chunk) >> next
        case Some((FollowerMsg.Fallback, _)) =>
          inner(req).pull.echo
        case Some((FollowerMsg.Aborted, _)) =>
          Pull.raiseError[IO](new IOException("coalesced leader stream aborted"))
        case None =>
          if receivedAny then Pull.raiseError[IO](new IOException("coalesced leader stream ended unexpectedly"))
          else inner(req).pull.echo

    go(follower.channel.stream, receivedAny = false).stream

  private def tryJoinExisting(wr: WireRequest, metadata: Map[String, String]): IO[Option[Follower]] =
    val key = keyFor(wr, metadata)
    IO.delay(inFlight.get(key)).flatMap {
      case null     => IO.pure(None)
      case existing =>
        Channel.bounded[IO, FollowerMsg](FollowerBufferChunks).flatMap { ch =>
          val follower = new Follower(wr.id, wr.method, ch)
          existing.state.modify {
            case FlightState.Open(fs) => (FlightState.Open(follower :: fs), Some(follower))
            case other                => (other, None)
          }
        }
    }

  private def applyBatch(req: RPCRequest): Stream[IO, ResponseFrame] =
    val acquire: IO[(List[(WireRequest, Follower)], List[WireRequest])] =
      req.body.values.toList
        .traverse(wr => tryJoinExisting(wr, req.metadata).map(wr -> _))
        .map(_.partitionMap {
          case (wr, Some(f)) => Left(wr -> f)
          case (wr, None)    => Right(wr)
        })

    val release: ((List[(WireRequest, Follower)], List[WireRequest])) => IO[Unit] = { case (joined, _) =>
      joined.traverse_ { case (_, f) => f.channel.close.void }
    }

    Stream.bracket(acquire)(release).flatMap {
      case (Nil, _) =>
        inner(req)
      case (joined, misses) =>
        val joinedStreams = joined.map { case (wr, f) =>
          followChannel(f, req.copy(body = RequestBody.single(wr)))
        }
        val missStream = NonEmptyList.fromList(misses).map { missList =>
          val missBody =
            if missList.tail.isEmpty then RequestBody.single(missList.head)
            else RequestBody.multiple(missList)
          inner(req.copy(body = missBody))
        }
        val allStreams = joinedStreams ++ missStream.toList
        if allStreams.size == 1 then allStreams.head
        else
          Stream.eval(Semaphore[IO](1)).flatMap { sem =>
            Stream.emits(allStreams).map(_.through(rpcObjectSyncPipe(sem))).parJoinUnbounded
          }
    }

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    if req.transport != Transport.Http then inner(req)
    else if req.body.shape == Shape.Multiple then applyBatch(req)
    else
      val wr  = req.body.values.head
      val key = keyFor(wr, req.metadata)

      val acquire: IO[Role] =
        Ref.of[IO, FlightState](FlightState.Open(Nil)).flatMap { stateRef =>
          val fresh = new Flight(stateRef)
          IO.delay(inFlight.putIfAbsent(key, fresh)).flatMap {
            case null     => IO.pure(Role.Leader(fresh))
            case existing =>
              Channel.bounded[IO, FollowerMsg](FollowerBufferChunks).flatMap { ch =>
                val follower = new Follower(wr.id, wr.method, ch)
                existing.state.modify {
                  case FlightState.Open(fs) => (FlightState.Open(follower :: fs), Role.Joined(follower))
                  case other                => (other, Role.Bypass)
                }
              }
          }
        }

      val release: Role => IO[Unit] =
        case Role.Leader(flight) =>
          IO.delay(inFlight.remove(key, flight)) *>
            flight.state
              .getAndSet(FlightState.Closed)
              .flatMap:
                case FlightState.Open(fs)      => sendAndClose(fs.reverse, FollowerMsg.Fallback)
                case FlightState.Streaming(fs) => sendAndClose(fs, FollowerMsg.Aborted)
                case FlightState.Closed        => IO.unit
        case Role.Joined(follower) =>
          follower.channel.close.void
        case Role.Bypass =>
          IO.unit

      Stream
        .bracket(acquire)(release)
        .flatMap:
          case Role.Leader(flight)   => inner(req).through(interceptLeader(key, flight))
          case Role.Joined(follower) => followChannel(follower, req)
          case Role.Bypass           => inner(req)

  override def healthCheck: Check = inner.healthCheck

  override def dependencies: Map[String, Remote] = Map("coalesces" -> inner)

object Coalesce:

  private val FollowerBufferChunks: Int = 64

  final case class Key(method: String, params: Option[Json], metadata: Map[String, String])

  private[remotes] enum FollowerMsg:
    case Frames(chunk: Chunk[ResponseFrame], isLast: Boolean)
    case Fallback
    case Aborted

  private[remotes] final class Follower(
      val id: RequestID,
      val method: RpcMethod,
      private[remotes] val channel: Channel[IO, FollowerMsg]
  )

  private[remotes] enum FlightState:
    case Open(followers: List[Follower])
    case Streaming(followers: List[Follower])
    case Closed

  private[remotes] final class Flight(
      private[remotes] val state: Ref[IO, FlightState]
  )

  private enum Role:
    case Leader(flight: Flight)
    case Joined(follower: Follower)
    case Bypass

  def make(
      inner: Remote,
      name: String,
      instruments: CoalesceInstruments = CoalesceInstruments.noop
  ): IO[Coalesce] =
    IO.delay(new ConcurrentHashMap[Key, Flight]())
      .map: inFlight =>
        new Coalesce(inner, inFlight, name, instruments)
