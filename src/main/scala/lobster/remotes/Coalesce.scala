// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.FiberIO
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Semaphore
import cats.effect.std.Supervisor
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

final case class CoalesceInstruments(
    joined: Counter[IO, Long],
    aborted: Counter[IO, Long] = Counter.noop[IO, Long]
):
  def recordJoined(method: RpcMethod, remoteName: Attribute[String]): IO[Unit] =
    joined.inc(remoteName, Attribute("method", method.value))

  def recordAborted(method: RpcMethod, remoteName: Attribute[String], reason: String): IO[Unit] =
    aborted.inc(remoteName, Attribute("method", method.value), Attribute("reason", reason))

object CoalesceInstruments:
  def init(meter: Meter[IO]): IO[CoalesceInstruments] =
    (
      meter
        .counter[Long]("lobster_remote_coalesce_joined_number")
        .withDescription("Number of JSON-RPC requests deduplicated by joining an identical in-flight upstream call")
        .withUnit("{request}")
        .create,
      meter
        .counter[Long]("lobster_remote_coalesce_aborted_number")
        .withDescription(
          "Number of coalesced follower streams aborted mid-stream due to channel overflow, upstream error, or leader abort"
        )
        .withUnit("{request}")
        .create
    ).mapN(CoalesceInstruments.apply)

  val noop: CoalesceInstruments =
    CoalesceInstruments(Counter.noop[IO, Long], Counter.noop[IO, Long])

/**
 * Deduplicates identical in-flight HTTP JSON-RPC requests (singleflight) across both single
 * requests and batches without splitting upstream batches.
 *
 * Single requests:
 *   - While the leader waits for the first chunk from `inner` (TTFB), concurrent callers with the
 *     same `(method, params, metadata)` attach a bounded `Channel` to the in-flight entry.
 *   - As soon as the first chunk arrives from upstream, the flight atomically transitions from
 *     `Open` to `Streaming` (and the key is removed from `inFlight`, so subsequent calls hit
 *     upstream — no caching):
 *     - 0 followers: pure passthrough (zero copies, zero channels, zero buffering).
 *     - N followers: each `Header`, `Body`, and `BodyEnd` chunk is fanned out live to all attached
 *       followers; `Body` chunks pass through zero-copy, and each follower's `id` is spliced into
 *       `Header` (when `id` precedes `result`, e.g. EVM) or `BodyEnd` (when `id` follows `result`,
 *       e.g. Solana).
 *
 * Batch requests (`Shape.Multiple`):
 *   - Each item checks `inFlight`: items matching an open flight (from a single request, another
 *     batch, or an earlier duplicate in the same batch) join as followers; remaining items are sent
 *     together in a single upstream batch (never amplified) and published as leaders in `inFlight`.
 *   - When `Header` carries `id` (EVM) or only one leader remains, fan-out is zero-copy streaming.
 *   - When `id` follows `result` (Solana) in a multi-leader batch and at least one leader has
 *     followers, the leader still streams live while bytes of the current object are teed up to
 *     `batchObjectMaxBytes` and dispatched on `BodyEnd`; oversized objects drop the buffer
 *     immediately and wake followers with `Fallback`.
 *   - Batch followers blocked on the batch object semaphore detect bounded-channel overflow before
 *     emitting any frame and fall back cleanly to `inner` instead of aborting the batch.
 *
 * WebSocket requests (`Transport.Ws`) pass through untouched.
 */
class Coalesce(
    inner: Remote,
    inFlight: ConcurrentHashMap[Coalesce.Key, Coalesce.Flight],
    name: String,
    instruments: CoalesceInstruments = CoalesceInstruments.noop,
    batchObjectMaxBytes: Int = Coalesce.DefaultBatchObjectMaxBytes,
    followerBufferChunks: Int = Coalesce.DefaultFollowerBufferChunks,
    supervisor: Option[Supervisor[IO]] = None
) extends Remote:

  import Coalesce.*

  private val nameAttribute = Attribute("remote.name", name)

  private val spawn: IO[Unit] => IO[FiberIO[Unit]] =
    supervisor.fold((io: IO[Unit]) => io.start)(_.supervise)

  private def keyFor(wr: WireRequest, metadata: Map[String, String]): Key =
    Key(wr.method.value, wr.params, metadata)

  private def trySendOrOverflow(f: Follower, msg: FollowerMsg): IO[Unit] =
    f.channel.trySend(msg).flatMap {
      case Right(true)  => IO.unit
      case Right(false) =>
        instruments.recordAborted(f.method, nameAttribute, "overflow") *> f.channel.close.void
      case Left(_) =>
        IO.unit
    }

  private def sendFinal(f: Follower, msg: FollowerMsg): IO[Unit] =
    trySendOrOverflow(f, msg) *> f.channel.close.void

  private def sendAndClose(followers: List[Follower], msg: FollowerMsg): IO[Unit] =
    followers.traverse_(f => f.channel.trySend(msg) *> f.channel.close.void)

  private def sendAborted(followers: List[Follower], reason: String): IO[Unit] =
    followers.traverse_ { f =>
      f.channel.trySend(FollowerMsg.Aborted).flatMap {
        case Right(true)  => instruments.recordAborted(f.method, nameAttribute, reason) *> f.channel.close.void
        case Right(false) => instruments.recordAborted(f.method, nameAttribute, "overflow") *> f.channel.close.void
        case Left(_)      => IO.unit
      }
    }

  private def broadcast(followers: List[Follower], frame: ResponseFrame): IO[Unit] =
    val msg = FollowerMsg.Frames(Chunk.singleton(frame), isLast = false)
    followers.traverse_(f => trySendOrOverflow(f, msg))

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

  private def startStreamingSingle(key: Key, flight: Flight): IO[Option[List[Follower]]] =
    IO.uncancelable { _ =>
      IO.delay(inFlight.remove(key, flight)) *>
        flight.state.modify {
          case FlightState.Open(Nil)       => (FlightState.LeaderOnly, Some(Nil))
          case FlightState.Open(followers) =>
            val ordered = followers.reverse
            (FlightState.Streaming(ordered), Some(ordered))
          case other => (other, None)
        }
    }

  private def startBatchAwaiting(
      leaders: List[(WireRequest, Key, Flight)]
  ): IO[Map[RequestID, (Flight, List[Follower])]] =
    IO.uncancelable { _ =>
      leaders
        .traverse { (wr, key, flight) =>
          IO.delay(inFlight.remove(key, flight)) *>
            flight.state.modify {
              case FlightState.Open(Nil)       => (FlightState.Closed, None)
              case FlightState.Open(followers) =>
                val ordered = followers.reverse
                (FlightState.AwaitingObject(ordered), Some(wr.id -> (flight, ordered)))
              case other => (other, None)
            }
        }
        .map(_.flatten.toMap)
    }

  private def releaseLeader(key: Key, flight: Flight, abortReason: String = "leader_aborted"): IO[Unit] =
    IO.delay(inFlight.remove(key, flight)) *>
      flight.state
        .getAndSet(FlightState.Closed)
        .flatMap:
          case FlightState.Open(fs)           => sendAndClose(fs.reverse, FollowerMsg.Fallback)
          case FlightState.AwaitingObject(fs) => sendAndClose(fs, FollowerMsg.Fallback)
          case FlightState.Streaming(fs)      => sendAborted(fs, abortReason)
          case FlightState.LeaderOnly         => IO.unit
          case FlightState.Closed             => IO.unit

  private def fanOutFrame(
      flight: Flight,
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
            trySendOrOverflow(f, msg).as((f, Some(fCtx)))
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
              sendFinal(f, msg)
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
                    sendFinal(f, msg)
                  }
                else sendAborted(followers.map(_._1), "invalid_id_bounds")
              case None =>
                sendAborted(followers.map(_._1), "missing_id")
        (sendEnd *> flight.state.set(FlightState.Closed)).as((Nil, headerIdSpliced, offset + e.size, true))

      case _ =>
        val notify =
          if offset == 0 then sendAndClose(followers.map(_._1), FollowerMsg.Fallback)
          else sendAborted(followers.map(_._1), "upstream_error")
        (notify *> flight.state.set(FlightState.Closed)).as((Nil, headerIdSpliced, offset, true))

  private def fanOutChunk(
      flight: Flight,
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
          val send =
            if ctx.from >= 0 && ctx.to <= full.length then
              followers.traverse_ { (f, _) =>
                val frames = ResponseFrame.withId(full, (ctx.from, ctx.to), f.id, meta)
                sendFinal(f, FollowerMsg.Frames(frames, isLast = true))
              }
            else sendAndClose(followers.map(_._1), FollowerMsg.Fallback)
          (send *> flight.state.set(FlightState.Closed)).as((Nil, true, full.length, true))
        case _ =>
          fanOutStep(flight, chunk, 0, followers, headerIdSpliced, offset)
    else fanOutStep(flight, chunk, 0, followers, headerIdSpliced, offset)

  private def fanOutStep(
      flight: Flight,
      chunk: Chunk[ResponseFrame],
      idx: Int,
      followers: List[(Follower, Option[IDContext])],
      headerIdSpliced: Boolean,
      offset: Int
  ): IO[(List[(Follower, Option[IDContext])], Boolean, Int, Boolean)] =
    if idx >= chunk.size || followers.isEmpty then IO.pure((followers, headerIdSpliced, offset, followers.isEmpty))
    else
      fanOutFrame(flight, chunk(idx), followers, headerIdSpliced, offset).flatMap {
        (nextF, nextSpliced, nextOff, done) =>
          if done then IO.pure((Nil, nextSpliced, nextOff, true))
          else fanOutStep(flight, chunk, idx + 1, nextF, nextSpliced, nextOff)
      }

  private def interceptLeader(key: Key, flight: Flight): Pipe[IO, ResponseFrame, ResponseFrame] =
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
          Pull.eval(fanOutChunk(flight, chunk, followers, headerIdSpliced, offset)).flatMap {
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
                Pull.eval(fanOutChunk(flight, chunk, followers.map(_ -> None), false, 0)).flatMap {
                  case (nextF, nextSpliced, nextOff, done) =>
                    if done then Pull.output(chunk) >> rest.pull.echo
                    else Pull.output(chunk) >> streamWithFollowers(rest, nextF, nextSpliced, nextOff)
                }
        case None =>
          Pull.done

    s => awaitFirstChunk(s).stream

  /**
   * Runs the upstream single-request stream on a supervised fiber so that if the leader client
   * disconnects after TTFB while followers are actively streaming, the upstream fiber stays
   * detached and completes delivery to all live followers instead of truncating them mid-stream.
   */
  private def runSingleLeader(req: RPCRequest, key: Key, flight: Flight): Stream[IO, ResponseFrame] =
    def sendLeader(leaderChan: Channel[IO, LeaderMsg], chunk: Chunk[ResponseFrame], alive: Boolean): IO[Boolean] =
      if !alive then IO.pure(false)
      else leaderChan.send(LeaderMsg.Data(chunk)).map(_.isRight)

    def hasLiveFollower(followers: List[(Follower, Option[IDContext])]): IO[Boolean] =
      followers.traverse { (f, _) => f.channel.isClosed.map(!_) }.map(_.exists(identity))

    def pumpLeaderOnly(s: Stream[IO, ResponseFrame], leaderChan: Channel[IO, LeaderMsg]): Pull[IO, Nothing, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty =>
          pumpLeaderOnly(rest, leaderChan)
        case Some((chunk, rest)) =>
          Pull.eval(leaderChan.send(LeaderMsg.Data(chunk))).flatMap {
            case Right(()) => pumpLeaderOnly(rest, leaderChan)
            case Left(_)   => Pull.done
          }
        case None =>
          Pull.done

    def pumpWithFollowers(
        s: Stream[IO, ResponseFrame],
        leaderChan: Channel[IO, LeaderMsg],
        followers: List[(Follower, Option[IDContext])],
        headerIdSpliced: Boolean,
        offset: Int,
        leaderAlive: Boolean
    ): Pull[IO, Nothing, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty =>
          pumpWithFollowers(rest, leaderChan, followers, headerIdSpliced, offset, leaderAlive)
        case Some((chunk, rest)) =>
          Pull.eval(fanOutChunk(flight, chunk, followers, headerIdSpliced, offset)).flatMap {
            case (nextF, nextSpliced, nextOff, done) =>
              Pull.eval(sendLeader(leaderChan, chunk, leaderAlive)).flatMap { nextLeaderAlive =>
                if done then
                  if nextLeaderAlive then pumpLeaderOnly(rest, leaderChan)
                  else Pull.done
                else if nextLeaderAlive then
                  pumpWithFollowers(rest, leaderChan, nextF, nextSpliced, nextOff, leaderAlive = true)
                else
                  Pull.eval(hasLiveFollower(nextF)).flatMap { anyLive =>
                    if anyLive then
                      pumpWithFollowers(rest, leaderChan, nextF, nextSpliced, nextOff, leaderAlive = false)
                    else Pull.done
                  }
              }
          }
        case None =>
          Pull.done

    def pumpFirstChunk(s: Stream[IO, ResponseFrame], leaderChan: Channel[IO, LeaderMsg]): Pull[IO, Nothing, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty =>
          pumpFirstChunk(rest, leaderChan)
        case Some((chunk, rest)) =>
          Pull
            .eval(startStreamingSingle(key, flight))
            .flatMap:
              case None =>
                Pull.done
              case Some(Nil) =>
                Pull.eval(leaderChan.send(LeaderMsg.Data(chunk))).flatMap {
                  case Right(()) => pumpLeaderOnly(rest, leaderChan)
                  case Left(_)   => Pull.done
                }
              case Some(followers) =>
                Pull.eval(fanOutChunk(flight, chunk, followers.map(_ -> None), false, 0)).flatMap {
                  case (nextF, nextSpliced, nextOff, done) =>
                    Pull.eval(sendLeader(leaderChan, chunk, alive = true)).flatMap { nextLeaderAlive =>
                      if done then
                        if nextLeaderAlive then pumpLeaderOnly(rest, leaderChan)
                        else Pull.done
                      else if nextLeaderAlive then
                        pumpWithFollowers(rest, leaderChan, nextF, nextSpliced, nextOff, leaderAlive = true)
                      else
                        Pull.eval(hasLiveFollower(nextF)).flatMap { anyLive =>
                          if anyLive then
                            pumpWithFollowers(rest, leaderChan, nextF, nextSpliced, nextOff, leaderAlive = false)
                          else Pull.done
                        }
                    }
                }
        case None =>
          Pull.done

    def startProducer: IO[(Channel[IO, LeaderMsg], FiberIO[Unit])] =
      for
        leaderChan <- Channel.bounded[IO, LeaderMsg](followerBufferChunks)
        producer = pumpFirstChunk(inner(req), leaderChan).stream.compile.drain
          .handleErrorWith { err =>
            leaderChan.send(LeaderMsg.Error(err)).void *>
              releaseLeader(key, flight, abortReason = "upstream_error")
          }
          .guarantee(
            releaseLeader(key, flight, abortReason = "upstream_ended") *>
              leaderChan.close.void
          )
        fiber <- spawn(producer)
      yield (leaderChan, fiber)

    def releaseConsumer(pair: (Channel[IO, LeaderMsg], FiberIO[Unit])): IO[Unit] =
      val (leaderChan, fiber) = pair
      leaderChan.close.void *>
        IO.uncancelable { _ =>
          flight.state
            .modify {
              case FlightState.Open(fs) =>
                (FlightState.Closed, (true, Some(fs.reverse)))
              case FlightState.LeaderOnly =>
                (FlightState.Closed, (true, None))
              case s: FlightState.Streaming =>
                // Active followers remain: leave upstream fiber detached to finish streaming.
                (s, (false, None))
              case other =>
                (other, (false, None))
            }
            .flatMap { (shouldCancel, fallbackFollowers) =>
              val cancelOp =
                if shouldCancel then IO.delay(inFlight.remove(key, flight)) *> fiber.cancel
                else IO.unit
              val notifyOp =
                fallbackFollowers.fold(IO.unit)(fs => sendAndClose(fs, FollowerMsg.Fallback))
              cancelOp *> notifyOp
            }
        }

    Stream.bracket(startProducer)(releaseConsumer).flatMap { (leaderChan, _) =>
      leaderChan.stream.flatMap:
        case LeaderMsg.Data(chunk) => Stream.chunk(chunk)
        case LeaderMsg.Error(err)  => Stream.raiseError[IO](err)
    }

  private def interceptBatchLeaders(
      leaders: List[(WireRequest, Key, Flight)]
  ): Pipe[IO, ResponseFrame, ResponseFrame] =

    def deliverBuffered(
        flight: Flight,
        followers: List[Follower],
        full: Array[Byte],
        ctx: IDContext,
        meta: Option[Chunk[Byte]]
    ): IO[Unit] =
      val send =
        if ctx.from >= 0 && ctx.to <= full.length then
          followers.traverse_ { f =>
            val frames = ResponseFrame.withId(full, (ctx.from, ctx.to), f.id, meta)
            sendFinal(f, FollowerMsg.Frames(frames, isLast = true))
          }
        else sendAndClose(followers, FollowerMsg.Fallback)
      send *> flight.state.set(FlightState.Closed)

    def processBatchChunk(
        chunk: Chunk[ResponseFrame],
        idx: Int,
        active: Map[RequestID, (Flight, List[Follower])],
        objState: BatchObjState
    ): IO[(Map[RequestID, (Flight, List[Follower])], BatchObjState)] =
      if idx >= chunk.size || (active.isEmpty && objState == BatchObjState.Idle) then IO.pure((active, objState))
      else
        (objState, chunk(idx)) match
          // Fast-path: complete single-chunk object (Header + BodyEnd adjacent in the same chunk).
          case (BatchObjState.Idle, ResponseFrame.Header(h, None))
              if idx + 1 < chunk.size && chunk(idx + 1).isInstanceOf[ResponseFrame.BodyEnd] =>
            val end = chunk(idx + 1).asInstanceOf[ResponseFrame.BodyEnd]
            end.id.flatMap(ctx => active.get(ctx.value).map((ctx, _))) match
              case Some((ctx, (flight, fs))) =>
                val totalLen = h.size + end.chunk.size
                val op       =
                  if totalLen <= batchObjectMaxBytes then
                    deliverBuffered(flight, fs, (h ++ end.chunk).toArray, ctx, end.metadata)
                  else sendAndClose(fs, FollowerMsg.Fallback) *> flight.state.set(FlightState.Closed)
                op *> processBatchChunk(chunk, idx + 2, active - ctx.value, BatchObjState.Idle)
              case None =>
                processBatchChunk(chunk, idx + 2, active, BatchObjState.Idle)

          // EVM-style Header with known ID: zero-copy live streaming to followers.
          case (BatchObjState.Idle, ResponseFrame.Header(h, Some(ctx))) =>
            active.get(ctx.value) match
              case None =>
                processBatchChunk(chunk, idx + 1, active, BatchObjState.Skipping)
              case Some((flight, fs)) if ctx.from >= 0 && ctx.to <= h.size =>
                val startDirect =
                  flight.state.set(FlightState.Streaming(fs)) *>
                    fs.traverse { f =>
                      val (patched, fCtx) = ResponseFrame.spliceId(h, ctx.from, ctx.to, f.id)
                      val msg             =
                        FollowerMsg.Frames(Chunk.singleton(ResponseFrame.Header(patched, Some(fCtx))), isLast = false)
                      trySendOrOverflow(f, msg).as((f, Some(fCtx)))
                    }
                startDirect.flatMap { updatedFs =>
                  processBatchChunk(
                    chunk,
                    idx + 1,
                    active - ctx.value,
                    BatchObjState.StreamingDirect(flight, updatedFs)
                  )
                }
              case Some((flight, fs)) =>
                (sendAndClose(fs, FollowerMsg.Fallback) *> flight.state.set(FlightState.Closed)) *>
                  processBatchChunk(chunk, idx + 1, active - ctx.value, BatchObjState.Skipping)

          // Solana-style multi-chunk Header without ID: bounded tee while leader streams live.
          case (BatchObjState.Idle, ResponseFrame.Header(h, None)) =>
            val next =
              if h.size > batchObjectMaxBytes then BatchObjState.Buffering(Chunk.empty, tooLarge = true)
              else BatchObjState.Buffering(h, tooLarge = false)
            processBatchChunk(chunk, idx + 1, active, next)

          case (BatchObjState.StreamingDirect(flight, fs), b: ResponseFrame.Body) =>
            broadcast(fs.map(_._1), b) *>
              processBatchChunk(chunk, idx + 1, active, BatchObjState.StreamingDirect(flight, fs))

          case (BatchObjState.StreamingDirect(flight, fs), ResponseFrame.BodyEnd(e, _, meta)) =>
            val sendEnd = fs.traverse_ { (f, fCtx) =>
              val msg = FollowerMsg.Frames(Chunk.singleton(ResponseFrame.BodyEnd(e, fCtx, meta)), isLast = true)
              sendFinal(f, msg)
            }
            (sendEnd *> flight.state.set(FlightState.Closed)) *>
              processBatchChunk(chunk, idx + 1, active, BatchObjState.Idle)

          case (BatchObjState.StreamingDirect(flight, fs), _: ResponseFrame.ErrorBodyEnd) =>
            (sendAborted(fs.map(_._1), "upstream_error") *> flight.state.set(FlightState.Closed)) *>
              processBatchChunk(chunk, idx + 1, active, BatchObjState.Idle)

          case (BatchObjState.StreamingDirect(flight, fs), _) =>
            (sendAborted(fs.map(_._1), "upstream_error") *> flight.state.set(FlightState.Closed)) *>
              processBatchChunk(chunk, idx + 1, active, BatchObjState.Skipping)

          case (BatchObjState.Buffering(acc, tooLarge), b: ResponseFrame.Body) =>
            val next =
              if tooLarge || acc.size + b.chunk.size > batchObjectMaxBytes then
                BatchObjState.Buffering(Chunk.empty, tooLarge = true)
              else BatchObjState.Buffering(acc ++ b.chunk, tooLarge = false)
            processBatchChunk(chunk, idx + 1, active, next)

          case (BatchObjState.Buffering(acc, tooLarge), ResponseFrame.BodyEnd(e, idOpt, meta)) =>
            idOpt.flatMap(ctx => active.get(ctx.value).map((ctx, _))) match
              case Some((ctx, (flight, fs))) =>
                val op =
                  if !tooLarge && acc.size + e.size <= batchObjectMaxBytes then
                    deliverBuffered(flight, fs, (acc ++ e).toArray, ctx, meta)
                  else sendAndClose(fs, FollowerMsg.Fallback) *> flight.state.set(FlightState.Closed)
                op *> processBatchChunk(chunk, idx + 1, active - ctx.value, BatchObjState.Idle)
              case None =>
                processBatchChunk(chunk, idx + 1, active, BatchObjState.Idle)

          case (_, ResponseFrame.ErrorBodyEnd(_, idOpt, _)) =>
            idOpt.flatMap(ctx => active.get(ctx.value).map((ctx.value, _))) match
              case Some((id, (flight, fs))) =>
                (sendAndClose(fs, FollowerMsg.Fallback) *> flight.state.set(FlightState.Closed)) *>
                  processBatchChunk(chunk, idx + 1, active - id, BatchObjState.Idle)
              case None =>
                processBatchChunk(chunk, idx + 1, active, BatchObjState.Idle)

          case (_, _: ResponseFrame.BodyEnd) =>
            processBatchChunk(chunk, idx + 1, active, BatchObjState.Idle)

          case (_, _: ResponseFrame.ErrorHeader | _: ResponseFrame.ErrorBody) =>
            processBatchChunk(chunk, idx + 1, active, BatchObjState.Skipping)

          case (other, _) =>
            processBatchChunk(chunk, idx + 1, active, other)

    def streamBatch(
        s: Stream[IO, ResponseFrame],
        active: Map[RequestID, (Flight, List[Follower])],
        objState: BatchObjState
    ): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty =>
          streamBatch(rest, active, objState)
        case Some((chunk, rest)) =>
          Pull.eval(processBatchChunk(chunk, 0, active, objState)).flatMap { (nextActive, nextState) =>
            if nextActive.isEmpty && nextState == BatchObjState.Idle then Pull.output(chunk) >> rest.pull.echo
            else Pull.output(chunk) >> streamBatch(rest, nextActive, nextState)
          }
        case None =>
          Pull.done

    def awaitFirstBatchChunk(s: Stream[IO, ResponseFrame]): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty =>
          awaitFirstBatchChunk(rest)
        case Some((chunk, rest)) =>
          Pull
            .eval(startBatchAwaiting(leaders))
            .flatMap: active =>
              if active.isEmpty then
                // Zero followers joined any item of this batch: pure passthrough.
                Pull.output(chunk) >> rest.pull.echo
              else
                Pull.eval(processBatchChunk(chunk, 0, active, BatchObjState.Idle)).flatMap { (nextActive, nextState) =>
                  if nextActive.isEmpty && nextState == BatchObjState.Idle then Pull.output(chunk) >> rest.pull.echo
                  else Pull.output(chunk) >> streamBatch(rest, nextActive, nextState)
                }
        case None =>
          Pull.done

    s => awaitFirstBatchChunk(s).stream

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

  private def followBatchItem(
      follower: Follower,
      itemReq: RPCRequest,
      sem: Semaphore[IO]
  ): Stream[IO, ResponseFrame] =
    // Drain the follower channel BEFORE acquiring `sem` so no batch item ever holds `sem` while
    // waiting on a leader (prevents intra-batch and cross-batch deadlocks and channel overflows).
    def collect(
        s: Stream[IO, FollowerMsg],
        acc: Vector[ResponseFrame],
        bytes: Int
    ): Pull[IO, Chunk[ResponseFrame], Unit] =
      s.pull.uncons1.flatMap:
        case Some((FollowerMsg.Frames(chunk, isLast), rest)) =>
          val nextBytes = bytes + chunk.foldLeft(0)(_ + _.byteSize)
          if nextBytes > batchObjectMaxBytes then Pull.eval(follower.channel.close.void)
          else if acc.isEmpty && isLast then Pull.output1(chunk)
          else
            val nextAcc = acc ++ chunk.toVector
            if isLast then Pull.output1(Chunk.from(nextAcc))
            else collect(rest, nextAcc, nextBytes)
        case Some((FollowerMsg.Fallback | FollowerMsg.Aborted, _)) | None =>
          Pull.done

    Stream
      .eval(collect(follower.channel.stream, Vector.empty, 0).stream.compile.last)
      .flatMap:
        case Some(frames) =>
          Stream.exec(instruments.recordJoined(follower.method, nameAttribute)) ++
            Stream.bracket(sem.acquire)(_ => sem.release).flatMap(_ => Stream.chunk(frames))
        case None =>
          inner(itemReq).through(rpcObjectSyncPipe(sem))

  private def tryJoinFlight(wr: WireRequest, existing: Flight): IO[Option[Follower]] =
    Channel.bounded[IO, FollowerMsg](followerBufferChunks).flatMap { ch =>
      val follower = new Follower(wr.id, wr.method, ch)
      existing.state.modify {
        case FlightState.Open(fs) => (FlightState.Open(follower :: fs), Some(follower))
        case other                => (other, None)
      }
    }

  private def releaseSingleLeader(key: Key, flight: Flight): IO[Unit] =
    IO.uncancelable { _ =>
      flight.state
        .modify {
          case FlightState.Open(fs)   => (FlightState.Closed, Some(fs.reverse))
          case FlightState.LeaderOnly => (FlightState.Closed, None)
          case other                  => (other, None)
        }
        .flatMap {
          case Some(fs) => IO.delay(inFlight.remove(key, flight)) *> sendAndClose(fs, FollowerMsg.Fallback)
          case None     => IO.unit
        }
    }

  private def applySingle(req: RPCRequest): Stream[IO, ResponseFrame] =
    val wr  = req.body.values.head
    val key = keyFor(wr, req.metadata)

    val acquire: IO[Role] =
      Ref.of[IO, FlightState](FlightState.Open(Nil)).flatMap { stateRef =>
        val fresh = new Flight(stateRef)
        IO.delay(inFlight.putIfAbsent(key, fresh)).flatMap {
          case null     => IO.pure(Role.Leader(fresh))
          case existing =>
            tryJoinFlight(wr, existing).map:
              case Some(follower) => Role.Joined(follower)
              case None           => Role.Bypass
        }
      }

    val release: Role => IO[Unit] =
      case Role.Leader(flight)   => releaseSingleLeader(key, flight)
      case Role.Joined(follower) => follower.channel.close.void
      case Role.Bypass           => IO.unit

    Stream
      .bracket(acquire)(release)
      .flatMap:
        case Role.Leader(flight)   => runSingleLeader(req, key, flight)
        case Role.Joined(follower) => followChannel(follower, req)
        case Role.Bypass           => inner(req)

  private def applyBatch(req: RPCRequest): Stream[IO, ResponseFrame] =
    val items = req.body.values.toList
    // Duplicate JSON-RPC IDs within the same batch make response-to-request correlation ambiguous
    // (a bypassed item's response could match a leader's ID); pass the whole batch through untouched.
    if items.map(_.id).distinct.size != items.size then inner(req)
    else
      val acquire: IO[BatchPlan] =
        items
          .foldM(
            (List.empty[(WireRequest, Key, Flight)], List.empty[WireRequest], List.empty[(WireRequest, Follower)])
          ) { case ((leaders, bypass, joined), wr) =>
            val key = keyFor(wr, req.metadata)
            IO.delay(inFlight.get(key)).flatMap {
              case existing if existing != null =>
                tryJoinFlight(wr, existing).map:
                  case Some(f) => (leaders, bypass, (wr, f) :: joined)
                  case None    => (leaders, wr :: bypass, joined)
              case null =>
                Ref.of[IO, FlightState](FlightState.Open(Nil)).flatMap { stateRef =>
                  val fresh = new Flight(stateRef)
                  IO.delay(inFlight.putIfAbsent(key, fresh)).flatMap {
                    case null =>
                      IO.pure(((wr, key, fresh) :: leaders, bypass, joined))
                    case existing =>
                      tryJoinFlight(wr, existing).map:
                        case Some(f) => (leaders, bypass, (wr, f) :: joined)
                        case None    => (leaders, wr :: bypass, joined)
                  }
                }
            }
          }
          .map { (leaders, bypass, joined) =>
            BatchPlan(leaders.reverse, bypass.reverse, joined.reverse)
          }

      val releaseLeaders: List[(WireRequest, Key, Flight)] => IO[Unit] =
        _.traverse_((_, key, flight) => releaseLeader(key, flight))

      val release: BatchPlan => IO[Unit] = plan =>
        plan.joined.traverse_((_, f) => f.channel.close.void) *>
          releaseLeaders(plan.leaders)

      Stream
        .bracket(acquire)(release)
        .flatMap { plan =>
          val upstreamItems = plan.leaders.map(_._1) ++ plan.bypass

          def upstreamStream: Option[Stream[IO, ResponseFrame]] =
            NonEmptyList.fromList(upstreamItems).map { nel =>
              val reqBody =
                if nel.tail.isEmpty then RequestBody.single(nel.head)
                else RequestBody.multiple(nel)
              val upstreamReq = req.withBody(reqBody)
              val raw         =
                if plan.leaders.isEmpty then inner(upstreamReq)
                else if nel.tail.isEmpty && plan.leaders.size == 1 then
                  val (_, key, flight) = plan.leaders.head
                  inner(upstreamReq).through(interceptLeader(key, flight))
                else inner(upstreamReq).through(interceptBatchLeaders(plan.leaders))
              // Release leader flights as soon as the upstream branch finishes (even on empty or
              // incomplete upstream responses) so intra-batch followers do not hang waiting for the
              // outer bracket finalizer. `releaseLeader` is idempotent.
              if plan.leaders.isEmpty then raw
              else raw.onFinalize(releaseLeaders(plan.leaders))
            }

          if plan.joined.isEmpty then upstreamStream.getOrElse(inner(req))
          else
            Stream.eval(Semaphore[IO](1)).flatMap { sem =>
              val leaderPart   = upstreamStream.map(_.through(rpcObjectSyncPipe(sem))).toList
              val followerPart = plan.joined.map { (wr, f) =>
                followBatchItem(f, req.withBody(RequestBody.single(wr)), sem)
              }
              Stream.emits(leaderPart ++ followerPart).parJoinUnbounded
            }
        }

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    if req.transport != Transport.Http then inner(req)
    else if req.body.shape == Shape.Single then applySingle(req)
    else applyBatch(req)

  override def healthCheck: Check = inner.healthCheck

  override def dependencies: Map[String, Remote] = Map("coalesces" -> inner)

object Coalesce:

  val DefaultFollowerBufferChunks: Int = 64
  val DefaultBatchObjectMaxBytes: Int  = 512 * 1024

  final case class Key(method: String, params: Option[Json], metadata: Map[String, String])

  private enum LeaderMsg:
    case Data(chunk: Chunk[ResponseFrame])
    case Error(err: Throwable)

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
    case LeaderOnly
    case AwaitingObject(followers: List[Follower])
    case Streaming(followers: List[Follower])
    case Closed

  private[remotes] final class Flight(
      private[remotes] val state: Ref[IO, FlightState]
  )

  private enum Role:
    case Leader(flight: Flight)
    case Joined(follower: Follower)
    case Bypass

  private final case class BatchPlan(
      leaders: List[(WireRequest, Key, Flight)],
      bypass: List[WireRequest],
      joined: List[(WireRequest, Follower)]
  )

  private enum BatchObjState:
    case Idle
    case Skipping
    case StreamingDirect(flight: Flight, followers: List[(Follower, Option[IDContext])])
    case Buffering(acc: Chunk[Byte], tooLarge: Boolean)

  def resource(
      inner: Remote,
      name: String,
      instruments: CoalesceInstruments = CoalesceInstruments.noop,
      batchObjectMaxBytes: Int = DefaultBatchObjectMaxBytes,
      followerBufferChunks: Int = DefaultFollowerBufferChunks
  ): Resource[IO, Coalesce] =
    for
      supervisor <- Supervisor[IO](await = false)
      inFlight   <- Resource.eval(IO.delay(new ConcurrentHashMap[Key, Flight]()))
    yield new Coalesce(
      inner,
      inFlight,
      name,
      instruments,
      batchObjectMaxBytes,
      followerBufferChunks,
      Some(supervisor)
    )

  def make(
      inner: Remote,
      name: String,
      instruments: CoalesceInstruments = CoalesceInstruments.noop,
      batchObjectMaxBytes: Int = DefaultBatchObjectMaxBytes,
      followerBufferChunks: Int = DefaultFollowerBufferChunks
  ): IO[Coalesce] =
    IO.delay(new ConcurrentHashMap[Key, Flight]())
      .map: inFlight =>
        new Coalesce(inner, inFlight, name, instruments, batchObjectMaxBytes, followerBufferChunks)
