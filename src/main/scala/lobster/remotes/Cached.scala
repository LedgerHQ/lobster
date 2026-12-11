// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.Deferred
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
import java.io.IOException
import java.util.concurrent.ConcurrentHashMap
import lobster.cache.ResponseCache
import org.typelevel.otel4s.Attribute
import scala.concurrent.duration.FiniteDuration

/**
 * Wraps an inner [[Remote]], serving recent successful responses from a process-wide cache.
 *
 * Cache key is `ResponseCache.Key(nodeId, method, paramsJson)` so each [[Cached]] instance namespaces
 * its own entries. The request `id` is excluded from the key (it is response-correlation only) and
 * is rewritten on cache hits so cached entries serve any caller's id.
 *
 * Errored responses (`ResponseFrame.Error`) are not cached; only frames reaching `BodyEnd` are.
 * The `"id":value` byte range is captured during the upstream parse (see [[IDContext]]), so
 * patching on a cache hit is a direct splice — no JSON re-parsing.
 *
 * When constructed via [[Cached.resource]] with `coalesce = true`, concurrent misses use a
 * Varnish-style *stream-while-fetch* (`StreamingFill`):
 *   - The single leader streams chunks to its client while appending them to a shared in-progress
 *     buffer (`Vector[ResponseFrame]`).
 *   - Any follower arriving at any point from `t = 0` until `BodyEnd` (closing the `TTFB -> BodyEnd`
 *     dead window) reads already-buffered chunks immediately at its own cursor and follows live
 *     chunks via `Deferred` signaling — zero bounded-channel overflow, zero duplicate buffering, and
 *     zero leader backpressure.
 *   - On `BodyEnd`, the leader populates Caffeine *before* removing the entry from `inFlight`, so
 *     there is no race window between streaming and cached reads.
 *   - Once the response header arrives (or a follower joins), the upstream fiber runs detached on a
 *     [[Supervisor]] so a leader client disconnect does not abort followers or cache population.
 */
class Cached(
    inner: Remote,
    cache: ResponseCache,
    ttl: FiniteDuration,
    name: String,
    instruments: Instruments = Instruments.noop,
    streamingCoalesce: Option[Cached.StreamingCoalesce] = None
) extends Remote:

  import Cached.*

  private val nodeId: Int = System.identityHashCode(this)

  private val nameAttribute = Attribute("remote.name", name)

  private def keyFor(wr: WireRequest, metadata: Map[String, String]): ResponseCache.Key =
    ResponseCache.Key(nodeId, wr.method.value, wr.params, metadata)

  private def writeThrough(req: RPCRequest): Stream[IO, ResponseFrame] =
    // Exclude ambiguous duplicate JSON-RPC IDs from caching so one item's response cannot
    // be stored under another item's cache key.
    val missByID = req.body.values.toList.groupBy(_.id).collect { case (id, List(wr)) => id -> wr }
    inner(req).through(intercept(missByID, req.metadata))

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(
        req.body.values.toList.traverse(wr => cache.get(keyFor(wr, req.metadata)).tupleLeft(wr))
      )
      .flatMap { lookups =>
        val (hits, misses) = lookups.partitionMap {
          case (wr, Some(entry)) => Left(wr -> entry)
          case (wr, None)        => Right(wr)
        }

        val recordOutcome = Stream.exec(
          instruments.recordCacheOutcome(hits.map((wr, _) => wr), hit = true, nameAttribute) *>
            instruments.recordCacheOutcome(misses, hit = false, nameAttribute)
        )

        val hitStream =
          Stream.emits(
            hits.flatMap((wr, entry) => ResponseFrame.withId(entry.bytes, entry.bounds, wr.id, entry.metadata).toList)
          )

        val responses = NonEmptyList.fromList(misses) match
          case None =>
            hitStream
          case Some(missList) =>
            streamingCoalesce match
              case Some(sc) if req.transport == Transport.Http =>
                hitStream ++ handleCoalescedMisses(req, missList, sc)
              case _ =>
                val missBody =
                  if missList.tail.isEmpty then RequestBody.single(missList.head)
                  else RequestBody.multiple(missList)
                hitStream ++ writeThrough(req.withBody(missBody))

        recordOutcome ++ responses
      }

  private def handleCoalescedMisses(
      req: RPCRequest,
      missList: NonEmptyList[WireRequest],
      sc: StreamingCoalesce
  ): Stream[IO, ResponseFrame] =
    if missList.tail.isEmpty then
      val wr  = missList.head
      val key = keyFor(wr, req.metadata)
      handleSingleMiss(req.withBody(RequestBody.single(wr)), wr, key, sc)
    else handleBatchMisses(req, missList, sc)

  private def handleSingleMiss(
      singleReq: RPCRequest,
      wr: WireRequest,
      key: ResponseCache.Key,
      sc: StreamingCoalesce
  ): Stream[IO, ResponseFrame] =
    Stream
      .eval(StreamingFill.create.flatMap { fresh =>
        IO.delay(sc.inFlight.putIfAbsent(key, fresh)).flatMap {
          case null     => IO.pure(Left(fresh))
          case existing =>
            existing.addFollower.map {
              case true  => Right(Some(existing))
              case false => Right(None)
            }
        }
      })
      .flatMap:
        case Left(fill) =>
          runLeader(singleReq, wr, key, fill, sc)
        case Right(Some(existing)) =>
          followFill(existing, singleReq, wr, sc)
        case Right(None) =>
          // The existing fill just completed; re-check cache before falling back to upstream.
          Stream
            .eval(cache.get(key))
            .flatMap:
              case Some(entry) =>
                Stream.exec(sc.instruments.recordJoined(wr.method, nameAttribute)) ++
                  Stream.chunk(ResponseFrame.withId(entry.bytes, entry.bounds, wr.id, entry.metadata))
              case None =>
                writeThrough(singleReq)

  private def handleBatchMisses(
      req: RPCRequest,
      missList: NonEmptyList[WireRequest],
      sc: StreamingCoalesce
  ): Stream[IO, ResponseFrame] =
    Stream
      .eval(
        missList.toList.traverse { wr =>
          val key = keyFor(wr, req.metadata)
          IO.delay(sc.inFlight.get(key)).flatMap {
            case existing if existing != null =>
              existing.addFollower.map {
                case true  => Left((wr, existing))
                case false => Right(wr)
              }
            case _ => IO.pure(Right(wr))
          }
        }
      )
      .flatMap { partitioned =>
        val (joined, remaining) = partitioned.partitionMap(identity)
        if joined.isEmpty then writeThrough(req.withBody(RequestBody.multiple(missList)))
        else
          Stream.eval(Semaphore[IO](1)).flatMap { sem =>
            val remainingPart = NonEmptyList.fromList(remaining).toList.map { rem =>
              val body =
                if rem.tail.isEmpty then RequestBody.single(rem.head)
                else RequestBody.multiple(rem)
              writeThrough(req.withBody(body)).through(rpcObjectSyncPipe(sem))
            }
            val joinedPart = joined.map { (wr, fill) =>
              followFill(fill, req.withBody(RequestBody.single(wr)), wr, sc).through(rpcObjectSyncPipe(sem))
            }
            Stream.emits(remainingPart ++ joinedPart).parJoinUnbounded
          }
      }

  /**
   * Runs the single-request upstream fetch on a supervised fiber, streaming every frame to the
   * leader client via `leaderChan` while appending cacheable frames to `fill` for concurrent
   * followers. On `BodyEnd`, populates Caffeine *before* removing `fill` from `inFlight` so there
   * is zero dead window between `TTFB` and `BodyEnd`.
   */
  private def runLeader(
      req: RPCRequest,
      wr: WireRequest,
      key: ResponseCache.Key,
      fill: StreamingFill,
      sc: StreamingCoalesce
  ): Stream[IO, ResponseFrame] =
    val maxBytes = cache.maxBytes

    def sendLeader(leaderChan: Channel[IO, LeaderMsg], frame: ResponseFrame, alive: Boolean): IO[Boolean] =
      if !alive then IO.pure(false)
      else leaderChan.send(LeaderMsg.Data(Chunk.singleton(frame))).map(_.isRight)

    def pumpRaw(s: Stream[IO, ResponseFrame], leaderChan: Channel[IO, LeaderMsg]): Pull[IO, Nothing, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty => pumpRaw(rest, leaderChan)
        case Some((chunk, rest))                  =>
          Pull
            .eval(leaderChan.send(LeaderMsg.Data(chunk)))
            .flatMap:
              case Right(()) => pumpRaw(rest, leaderChan)
              case Left(_)   => Pull.done
        case None => Pull.done

    def pumpFilling(
        s: Stream[IO, ResponseFrame],
        leaderChan: Channel[IO, LeaderMsg],
        leaderAlive: Boolean
    ): Pull[IO, Nothing, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty =>
          pumpFilling(rest, leaderChan, leaderAlive)
        case Some((chunk, rest)) =>
          def step(idx: Int, alive: Boolean, aborted: Boolean): Pull[IO, Nothing, (Boolean, Boolean)] =
            if idx >= chunk.size then Pull.pure((alive, aborted))
            else
              val frame = chunk(idx)
              if aborted then
                if !alive then Pull.pure((false, true))
                else Pull.eval(sendLeader(leaderChan, frame, alive)).flatMap(a => step(idx + 1, a, aborted = true))
              else
                frame match
                  case h: ResponseFrame.Header =>
                    Pull
                      .eval(fill.append(h, maxBytes, sc.inFlight, key))
                      .flatMap { ok =>
                        Pull.eval(sendLeader(leaderChan, h, alive)).flatMap(a => step(idx + 1, a, aborted = !ok))
                      }

                  case b: ResponseFrame.Body =>
                    Pull
                      .eval(fill.append(b, maxBytes, sc.inFlight, key))
                      .flatMap { ok =>
                        Pull.eval(sendLeader(leaderChan, b, alive)).flatMap(a => step(idx + 1, a, aborted = !ok))
                      }

                  case e: ResponseFrame.BodyEnd =>
                    val finishOp = fill.finish(e, maxBytes, sc.inFlight, key) { allBytes =>
                      e.id match
                        case Some(ctx) if ctx.value == wr.id =>
                          cache.put(key, allBytes, wr.id, (ctx.from, ctx.to), ttl, e.metadata)
                        case _ => IO.unit
                    }
                    Pull.eval(finishOp *> sendLeader(leaderChan, e, alive)).flatMap { a =>
                      step(idx + 1, a, aborted = true)
                    }

                  case other =>
                    Pull.eval(fill.abort(sc.inFlight, key) *> sendLeader(leaderChan, other, alive)).flatMap { a =>
                      step(idx + 1, a, aborted = true)
                    }

          step(0, leaderAlive, aborted = false).flatMap { (nextAlive, aborted) =>
            if aborted then if nextAlive then pumpRaw(rest, leaderChan) else Pull.done
            else pumpFilling(rest, leaderChan, nextAlive)
          }
        case None =>
          Pull.done

    val startProducer: IO[(Channel[IO, LeaderMsg], FiberIO[Unit])] =
      Channel.bounded[IO, LeaderMsg](LeaderChannelCapacity).flatMap { leaderChan =>
        val producer =
          pumpFilling(inner(req), leaderChan, leaderAlive = true).stream.compile.drain
            .handleErrorWith { err =>
              fill.abort(sc.inFlight, key) *> leaderChan.send(LeaderMsg.Error(err)).void
            }
            .guarantee(fill.abortIfIncomplete(sc.inFlight, key) *> leaderChan.close.void)

        sc.supervisor.supervise(producer).map((leaderChan, _))
      }

    val releaseConsumer: ((Channel[IO, LeaderMsg], FiberIO[Unit])) => IO[Unit] = { case (leaderChan, fiber) =>
      leaderChan.close *>
        fill.shouldCancelOnLeaderLeave.flatMap { shouldCancel =>
          if shouldCancel then fill.abort(sc.inFlight, key) *> fiber.cancel
          else IO.unit
        }
    }

    Stream.bracket(startProducer)(releaseConsumer).flatMap { (leaderChan, _) =>
      leaderChan.stream.flatMap:
        case LeaderMsg.Data(chunk) => Stream.chunk(chunk)
        case LeaderMsg.Error(err)  => Stream.raiseError[IO](err)
    }

  /**
   * Varnish-style `ObjIterate` + `ObjWaitExtend`: reads frames already buffered in `fill` at an
   * independent cursor `idx` (splicing the follower's `wr.id` on `Header` or `BodyEnd`, passing
   * `Body` chunks through zero-copy), and awaits `state.signal` only when caught up to the leader.
   */
  private def followFill(
      fill: StreamingFill,
      singleReq: RPCRequest,
      wr: WireRequest,
      sc: StreamingCoalesce
  ): Stream[IO, ResponseFrame] =
    def spliceAndEmit(
        frame: ResponseFrame,
        offset: Int,
        headerIdSpliced: Boolean,
        splicedCtx: Option[IDContext]
    ): Option[(ResponseFrame, Int, Boolean, Option[IDContext], Boolean)] =
      frame match
        case ResponseFrame.Header(h, Some(ctx)) if ctx.from >= 0 && ctx.to <= h.size =>
          val (patched, fCtx) = ResponseFrame.spliceId(h, ctx.from, ctx.to, wr.id)
          Some((ResponseFrame.Header(patched, Some(fCtx)), h.size, true, Some(fCtx), false))

        case h: ResponseFrame.Header =>
          Some((h, h.chunk.size, false, None, false))

        case b: ResponseFrame.Body =>
          Some((b, offset + b.chunk.size, headerIdSpliced, splicedCtx, false))

        case ResponseFrame.BodyEnd(e, idOpt, meta) =>
          if headerIdSpliced then
            Some((ResponseFrame.BodyEnd(e, splicedCtx, meta), offset + e.size, true, splicedCtx, true))
          else
            idOpt.flatMap { ctx =>
              val localFrom = ctx.from - offset
              val localTo   = ctx.to - offset
              if localFrom >= 0 && localTo <= e.size then
                val (patched, localCtx) = ResponseFrame.spliceId(e, localFrom, localTo, wr.id)
                val fullCtx             = IDContext(wr.id, ctx.from, ctx.from + (localCtx.to - localCtx.from))
                Some((ResponseFrame.BodyEnd(patched, Some(fullCtx), meta), offset + e.size, false, Some(fullCtx), true))
              else None
            }

        case _ => None

    def loop(
        idx: Int,
        offset: Int,
        headerIdSpliced: Boolean,
        splicedCtx: Option[IDContext],
        emittedAny: Boolean
    ): Pull[IO, ResponseFrame, Unit] =
      Pull.eval(fill.state.get).flatMap { st =>
        if idx < st.frames.size then
          // Fast-path when the entire response is already buffered and we haven't emitted anything
          // yet: handles rare cases where `"id"` spans across chunk boundaries cleanly.
          if !emittedAny && st.status == FillStatus.Done && st.finalBytes.isDefined then
            val (bytes, bounds, meta) = st.finalBytes.get
            val frames                = ResponseFrame.withId(bytes, bounds, wr.id, meta)
            Pull.eval(sc.instruments.recordJoined(wr.method, nameAttribute)) >>
              Pull.output(frames) >> Pull.done
          else
            spliceAndEmit(st.frames(idx), offset, headerIdSpliced, splicedCtx) match
              case Some((out, nextOffset, nextSpliced, nextCtx, isLast)) =>
                val record =
                  if !emittedAny then Pull.eval(sc.instruments.recordJoined(wr.method, nameAttribute))
                  else Pull.done
                val next =
                  if isLast then Pull.done
                  else loop(idx + 1, nextOffset, nextSpliced, nextCtx, emittedAny = true)
                record >> Pull.output1(out) >> next
              case None =>
                if !emittedAny then writeThrough(singleReq).pull.echo
                else
                  Pull.eval(sc.instruments.recordAborted(wr.method, nameAttribute, "splice_failed")) >>
                    Pull.raiseError[IO](new IOException("cached leader stream id splice failed"))
        else
          st.status match
            case FillStatus.Filling =>
              Pull.eval(st.signal.get) >> loop(idx, offset, headerIdSpliced, splicedCtx, emittedAny)
            case FillStatus.Done =>
              Pull.done
            case FillStatus.Aborted =>
              if !emittedAny then writeThrough(singleReq).pull.echo
              else
                Pull.eval(sc.instruments.recordAborted(wr.method, nameAttribute, "leader_aborted")) >>
                  Pull.raiseError[IO](new IOException("cached leader stream aborted"))
      }

    Stream
      .bracket(IO.unit)(_ => fill.removeFollower)
      .flatMap(_ => loop(0, 0, headerIdSpliced = false, splicedCtx = None, emittedAny = false).stream)

  /**
   * Accumulate frame bytes per response object up to `cache.maxBytes`; on BodyEnd, store the flat
   * chunk in the cache keyed by the corresponding miss request. Responses exceeding `cache.maxBytes`
   * drop the accumulator immediately and keep streaming without caching.
   */
  private def intercept(
      missByID: Map[RequestID, WireRequest],
      metadata: Map[String, String]
  ): Pipe[IO, ResponseFrame, ResponseFrame] =
    val maxBytes = cache.maxBytes

    def go(s: Stream[IO, ResponseFrame], acc: Chunk[Byte], tooLarge: Boolean): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty =>
          go(rest, acc, tooLarge)
        case Some((chunk, rest)) =>
          def step(
              idx: Int,
              curAcc: Chunk[Byte],
              curTooLarge: Boolean
          ): Pull[IO, ResponseFrame, (Chunk[Byte], Boolean)] =
            if idx >= chunk.size then Pull.pure((curAcc, curTooLarge))
            else
              chunk(idx) match
                case h: ResponseFrame.Header =>
                  if curTooLarge || curAcc.size.toLong + h.chunk.size > maxBytes then step(idx + 1, Chunk.empty, true)
                  else step(idx + 1, curAcc ++ h.chunk, false)
                case b: ResponseFrame.Body =>
                  if curTooLarge || curAcc.size.toLong + b.chunk.size > maxBytes then step(idx + 1, Chunk.empty, true)
                  else step(idx + 1, curAcc ++ b.chunk, false)
                case e: ResponseFrame.BodyEnd =>
                  val cacheOp =
                    if curTooLarge || curAcc.size.toLong + e.chunk.size > maxBytes then IO.unit
                    else
                      val allBytes = curAcc ++ e.chunk
                      e.id.flatMap(ctx => missByID.get(ctx.value).map(ctx -> _)) match
                        case Some((ctx, wr)) =>
                          cache.put(keyFor(wr, metadata), allBytes.toArray, wr.id, (ctx.from, ctx.to), ttl, e.metadata)
                        case None => IO.unit
                  Pull.eval(cacheOp) >> step(idx + 1, Chunk.empty, false)
                case _ =>
                  step(idx + 1, Chunk.empty, false)

          step(0, acc, tooLarge).flatMap: (nextAcc, nextTooLarge) =>
            Pull.output(chunk) >> go(rest, nextAcc, nextTooLarge)
        case None => Pull.done

    s => go(s, Chunk.empty, tooLarge = false).stream

  override def healthCheck: Check = inner.healthCheck

  override def dependencies: Map[String, Remote] = Map("cached" -> inner)

object Cached:

  private val LeaderChannelCapacity: Int = 16

  private enum LeaderMsg:
    case Data(chunk: Chunk[ResponseFrame])
    case Error(err: Throwable)

  private[remotes] enum FillStatus:
    case Filling
    case Done
    case Aborted

  private[remotes] final case class FillState(
      frames: Vector[ResponseFrame],
      totalBytes: Long,
      followers: Int,
      status: FillStatus,
      signal: Deferred[IO, Unit],
      finalBytes: Option[(Array[Byte], (Int, Int), Option[Chunk[Byte]])] = None
  )

  private[remotes] final class StreamingFill(val state: Ref[IO, FillState]):

    def addFollower: IO[Boolean] =
      state.modify { st =>
        st.status match
          case FillStatus.Filling => (st.copy(followers = st.followers + 1), true)
          case _                  => (st, false)
      }

    def removeFollower: IO[Unit] =
      state.update(st => st.copy(followers = math.max(0, st.followers - 1)))

    def shouldCancelOnLeaderLeave: IO[Boolean] =
      state.get.map { st =>
        // Cancel upstream only if we haven't received the header yet and no followers joined.
        // Once TTFB has arrived or followers are attached, keep the supervised fiber running to
        // finish serving followers and populate Caffeine.
        st.status == FillStatus.Filling && st.frames.isEmpty && st.followers == 0
      }

    def append(
        frame: ResponseFrame,
        maxBytes: Long,
        inFlight: ConcurrentHashMap[ResponseCache.Key, StreamingFill],
        key: ResponseCache.Key
    ): IO[Boolean] =
      Deferred[IO, Unit].flatMap { nextSig =>
        state
          .modify { st =>
            if st.status != FillStatus.Filling then (st, (None, false))
            else
              val nextBytes = st.totalBytes + frame.byteSize
              if nextBytes > maxBytes then
                (
                  st.copy(frames = Vector.empty, totalBytes = 0L, status = FillStatus.Aborted),
                  (Some(st.signal), false)
                )
              else
                (
                  st.copy(frames = st.frames :+ frame, totalBytes = nextBytes, signal = nextSig),
                  (Some(st.signal), true)
                )
          }
          .flatMap { (oldSig, ok) =>
            val removeOp = if !ok then IO.delay(inFlight.remove(key, this)).void else IO.unit
            removeOp *> oldSig.traverse_(_.complete(()).void).as(ok)
          }
      }

    def finish(
        end: ResponseFrame.BodyEnd,
        maxBytes: Long,
        inFlight: ConcurrentHashMap[ResponseCache.Key, StreamingFill],
        key: ResponseCache.Key
    )(putCache: Array[Byte] => IO[Unit]): IO[Unit] =
      state.get.flatMap { snap =>
        if snap.status != FillStatus.Filling then IO.unit
        else
          val total = snap.totalBytes + end.byteSize
          if total > maxBytes then abort(inFlight, key)
          else
            val allFrames = snap.frames :+ end
            val flat      = StreamingFill.flattenBytes(allFrames, total.toInt)
            val boundsOpt = end.id.map(ctx => (flat, (ctx.from, ctx.to), end.metadata))
            // Populate Caffeine BEFORE removing from inFlight so there is zero dead window.
            putCache(flat) *>
              state
                .modify { st =>
                  if st.status != FillStatus.Filling then (st, None)
                  else
                    (
                      st.copy(
                        frames = st.frames :+ end,
                        totalBytes = total,
                        status = FillStatus.Done,
                        finalBytes = boundsOpt
                      ),
                      Some(st.signal)
                    )
                }
                .flatMap { oldSig =>
                  IO.delay(inFlight.remove(key, this)) *> oldSig.traverse_(_.complete(()).void)
                }
      }

    def abort(
        inFlight: ConcurrentHashMap[ResponseCache.Key, StreamingFill],
        key: ResponseCache.Key
    ): IO[Unit] =
      state
        .modify { st =>
          if st.status != FillStatus.Filling then (st, None)
          else (st.copy(frames = Vector.empty, totalBytes = 0L, status = FillStatus.Aborted), Some(st.signal))
        }
        .flatMap { oldSig =>
          IO.delay(inFlight.remove(key, this)) *> oldSig.traverse_(_.complete(()).void)
        }

    def abortIfIncomplete(
        inFlight: ConcurrentHashMap[ResponseCache.Key, StreamingFill],
        key: ResponseCache.Key
    ): IO[Unit] =
      abort(inFlight, key)

  private[remotes] object StreamingFill:
    def create: IO[StreamingFill] =
      for
        sig <- Deferred[IO, Unit]
        ref <- Ref.of[IO, FillState](FillState(Vector.empty, 0L, 0, FillStatus.Filling, sig))
      yield new StreamingFill(ref)

    private[remotes] def flattenBytes(frames: Vector[ResponseFrame], size: Int): Array[Byte] =
      val out = new Array[Byte](size)
      var pos = 0
      frames.foreach { f =>
        val c = f.bytes
        c.copyToArray(out, pos)
        pos += c.size
      }
      out

  final class StreamingCoalesce(
      val inFlight: ConcurrentHashMap[ResponseCache.Key, StreamingFill],
      val supervisor: Supervisor[IO],
      val instruments: CoalesceInstruments
  )

  def resource(
      inner: Remote,
      cache: ResponseCache,
      ttl: FiniteDuration,
      name: String,
      instruments: Instruments = Instruments.noop,
      coalesce: Boolean = false,
      coalesceInstruments: CoalesceInstruments = CoalesceInstruments.noop
  ): Resource[IO, Cached] =
    if !coalesce then Resource.pure(new Cached(inner, cache, ttl, name, instruments))
    else
      for
        supervisor <- Supervisor[IO](await = false)
        inFlight   <- Resource.eval(IO.delay(new ConcurrentHashMap[ResponseCache.Key, StreamingFill]()))
      yield new Cached(
        inner,
        cache,
        ttl,
        name,
        instruments,
        streamingCoalesce = Some(new StreamingCoalesce(inFlight, supervisor, coalesceInstruments))
      )
