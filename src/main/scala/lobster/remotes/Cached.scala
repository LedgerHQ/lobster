// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.FiberIO
import cats.effect.IO
import cats.effect.Resource
import cats.effect.std.Semaphore
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import fs2.concurrent.Channel
import java.util.concurrent.ConcurrentHashMap
import lobster.cache.ResponseCache
import lobster.cache.StreamingFill
import org.typelevel.otel4s.Attribute
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration

/**
 * Wraps an inner [[Remote]], serving recent successful responses from a process-wide cache and
 * coalescing concurrent identical HTTP misses via Varnish-style *stream-while-fetch*
 * ([[StreamingFill]]):
 *   - Cache hits are served directly from Caffeine with caller `id` spliced (zero JSON re-parsing).
 *   - On concurrent misses, one leader fetches upstream while appending frames to a shared
 *     [[StreamingFill]]; followers arriving at any point from `t = 0` until `BodyEnd` stream from
 *     the shared buffer at their own cursor — zero `TTFB -> BodyEnd` dead window, zero N+1
 *     buffering or duplicate `cache.put`, and zero slow-follower channel overflow.
 *   - Once TTFB arrives or a follower attaches, the leader's upstream fiber runs detached on a
 *     [[Supervisor]] so a leader disconnect does not truncate followers or abort cache population.
 *   - Setting `ttl <= 0` skips Caffeine storage and acts as pure in-flight request deduplication.
 */
class Cached(
    inner: Remote,
    cache: ResponseCache,
    ttl: FiniteDuration,
    name: String,
    instruments: Instruments = Instruments.noop,
    supervisor: Option[Supervisor[IO]] = None
) extends Remote:

  import Cached.*

  private val nodeId: Int          = System.identityHashCode(this)
  private val nameAttribute        = Attribute("remote.name", name)
  private val inFlight             = new ConcurrentHashMap[ResponseCache.Key, StreamingFill]()
  private val shouldStore: Boolean = ttl > Duration.Zero

  private val spawn: IO[Unit] => IO[FiberIO[Unit]] =
    supervisor.fold((io: IO[Unit]) => io.start)(_.supervise)

  private def keyFor(wr: WireRequest, metadata: Map[String, String]): ResponseCache.Key =
    ResponseCache.Key(nodeId, wr.method.value, wr.params, metadata)

  private def removeEntry(key: ResponseCache.Key, fill: StreamingFill): IO[Unit] =
    IO.delay(inFlight.remove(key, fill)).void

  private def recheckCache(key: ResponseCache.Key): IO[Option[ResponseCache.Entry]] =
    if shouldStore then cache.get(key) else IO.pure(None)

  private def storeIfEnabled(
      key: ResponseCache.Key,
      bytes: Array[Byte],
      wr: WireRequest,
      ctx: IDContext,
      metadata: Option[Chunk[Byte]]
  ): IO[Unit] =
    if shouldStore && StreamingFill.validBounds(ctx.from, ctx.to, bytes.length) then
      cache.put(key, bytes, wr.id, (ctx.from, ctx.to), ttl, metadata)
    else IO.unit

  private def writeThrough(req: RPCRequest): Stream[IO, ResponseFrame] =
    // Exclude ambiguous duplicate JSON-RPC IDs from caching so one item's response cannot
    // be stored under another item's cache key.
    val missByID = req.body.values.toList.groupBy(_.id).collect { case (id, List(wr)) => id -> wr }
    inner(req).through(intercept(missByID, req.metadata))

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(
        req.body.values.toList.traverse { wr =>
          if shouldStore then cache.get(keyFor(wr, req.metadata)).tupleLeft(wr)
          else IO.pure((wr, None))
        }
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
          case None           => hitStream
          case Some(missList) =>
            if req.transport == Transport.Http then hitStream ++ handleHttpMisses(req, missList)
            else
              val missBody =
                if missList.tail.isEmpty then RequestBody.single(missList.head)
                else RequestBody.multiple(missList)
              hitStream ++ writeThrough(req.withBody(missBody))

        recordOutcome ++ responses
      }

  private def handleHttpMisses(req: RPCRequest, missList: NonEmptyList[WireRequest]): Stream[IO, ResponseFrame] =
    if missList.tail.isEmpty then
      val wr  = missList.head
      val key = keyFor(wr, req.metadata)
      handleSingleMiss(req.withBody(RequestBody.single(wr)), wr, key)
    else handleBatchMisses(req, missList)

  /**
   * Atomically claims leadership (rechecking Caffeine after winning the reservation and starting
   * the detached upstream producer inside the same bracket) or attaches as a follower with
   * guaranteed release on cancellation.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_hash.c#L429 Varnish HSH_Lookup (busy objcore)]]
   */
  private def handleSingleMiss(
      singleReq: RPCRequest,
      wr: WireRequest,
      key: ResponseCache.Key
  ): Stream[IO, ResponseFrame] =
    val acquire: IO[SingleAcquisition] =
      StreamingFill.create.flatMap { fresh =>
        IO.delay(inFlight.putIfAbsent(key, fresh)).flatMap {
          case null =>
            // Won the reservation: recheck Caffeine in case a prior leader just populated it
            // and exited inFlight between our initial lookup and putIfAbsent.
            val rem = removeEntry(key, fresh)
            recheckCache(key).flatMap {
              case Some(entry) =>
                fresh.completeFromCache(entry, rem).as(SingleAcquisition.CacheHit(entry))
              case None =>
                startLeaderProducer(singleReq, wr, key, fresh)
                  .map { case (leaderChan, fiber) => SingleAcquisition.Leader(fresh, leaderChan, fiber) }
                  .onError(_ => fresh.abort(rem))
            }

          case existing =>
            existing.addFollower.flatMap {
              case true  => IO.pure(SingleAcquisition.Joined(existing))
              case false =>
                recheckCache(key).map {
                  case Some(entry) => SingleAcquisition.CacheHit(entry)
                  case None        => SingleAcquisition.Fallback
                }
            }
        }
      }

    val release: SingleAcquisition => IO[Unit] = {
      case SingleAcquisition.Leader(fill, leaderChan, fiber) =>
        val rem = removeEntry(key, fill)
        fill.tryAbortIfIdle(rem).flatMap { aborted =>
          if aborted then fiber.cancel *> leaderChan.close.void *> leaderChan.stream.compile.drain
          else
            // Producer stays detached for live followers / cache population.
            // FS2 Channel.close does not unblock an already-blocked `send` on a full channel;
            // draining after close immediately unblocks any pending send so the producer finishes.
            leaderChan.close *> leaderChan.stream.compile.drain
        }
      case SingleAcquisition.Joined(fill) =>
        fill.removeFollower
      case SingleAcquisition.CacheHit(_) | SingleAcquisition.Fallback =>
        IO.unit
    }

    Stream.bracket(acquire)(release).flatMap {
      case SingleAcquisition.Leader(_, leaderChan, _) =>
        leaderChan.stream.flatMap:
          case LeaderMsg.Data(chunk) => Stream.chunk(chunk)
          case LeaderMsg.Error(err)  => Stream.raiseError[IO](err)

      case SingleAcquisition.Joined(existing) =>
        existing.follow(
          id = wr.id,
          onFirstFrame = instruments.recordCoalesceJoined(wr.method, nameAttribute),
          fallback = writeThrough(singleReq)
        )

      case SingleAcquisition.CacheHit(entry) =>
        Stream.exec(instruments.recordCoalesceJoined(wr.method, nameAttribute)) ++
          Stream.chunk(ResponseFrame.withId(entry.bytes, entry.bounds, wr.id, entry.metadata))

      case SingleAcquisition.Fallback =>
        writeThrough(singleReq)
    }

  private def handleBatchMisses(req: RPCRequest, missList: NonEmptyList[WireRequest]): Stream[IO, ResponseFrame] =
    val items = missList.toList
    // Duplicate JSON-RPC IDs within the same batch make response-to-request correlation ambiguous;
    // bypass coalescing for the batch and let writeThrough filter out duplicate IDs from caching.
    if items.map(_.id).distinct.size != items.size then writeThrough(req.withBody(RequestBody.multiple(missList)))
    else
      val acquire: IO[BatchPlan] =
        items
          .foldM(
            (
              List.empty[BatchLeader],
              List.empty[WireRequest],
              List.empty[(WireRequest, StreamingFill)],
              List.empty[(WireRequest, ResponseCache.Entry)]
            )
          ) { case ((leaders, bypass, joined, lateHits), wr) =>
            val key = keyFor(wr, req.metadata)

            def handleExisting(existing: StreamingFill): IO[
              (
                  List[BatchLeader],
                  List[WireRequest],
                  List[(WireRequest, StreamingFill)],
                  List[(WireRequest, ResponseCache.Entry)]
              )
            ] =
              existing.addFollower.flatMap {
                case true  => IO.pure((leaders, bypass, (wr, existing) :: joined, lateHits))
                case false =>
                  recheckCache(key).map {
                    case Some(entry) => (leaders, bypass, joined, (wr, entry) :: lateHits)
                    case None        => (leaders, wr :: bypass, joined, lateHits)
                  }
              }

            IO.delay(inFlight.get(key)).flatMap {
              case existing if existing != null =>
                handleExisting(existing)
              case null =>
                StreamingFill.create.flatMap { fresh =>
                  IO.delay(inFlight.putIfAbsent(key, fresh)).flatMap {
                    case null =>
                      val rem = removeEntry(key, fresh)
                      recheckCache(key).flatMap {
                        case Some(entry) =>
                          fresh.completeFromCache(entry, rem).as((leaders, bypass, joined, (wr, entry) :: lateHits))
                        case None =>
                          IO.pure((BatchLeader(wr, key, fresh) :: leaders, bypass, joined, lateHits))
                      }
                    case existing =>
                      handleExisting(existing)
                  }
                }
            }
          }
          .map { (leaders, bypass, joined, lateHits) =>
            BatchPlan(leaders.reverse, bypass.reverse, joined.reverse, lateHits.reverse)
          }

      val abortLeaders: List[BatchLeader] => IO[Unit] =
        _.traverse_(l => l.fill.abort(removeEntry(l.key, l.fill)))

      val release: BatchPlan => IO[Unit] = plan =>
        plan.joined.traverse_((_, fill) => fill.removeFollower) *>
          abortLeaders(plan.leaders)

      Stream.bracket(acquire)(release).flatMap { plan =>
        val lateHitStream: Stream[IO, ResponseFrame] =
          if plan.lateHits.isEmpty then Stream.empty
          else
            Stream.exec(
              plan.lateHits.traverse_((wr, _) => instruments.recordCoalesceJoined(wr.method, nameAttribute))
            ) ++ Stream.emits(
              plan.lateHits
                .flatMap((wr, entry) => ResponseFrame.withId(entry.bytes, entry.bounds, wr.id, entry.metadata).toList)
            )

        val upstreamItems                                     = plan.leaders.map(_.wr) ++ plan.bypass
        val upstreamStream: Option[Stream[IO, ResponseFrame]] =
          NonEmptyList.fromList(upstreamItems).map { nel =>
            val body =
              if nel.tail.isEmpty then RequestBody.single(nel.head)
              else RequestBody.multiple(nel)
            val raw =
              if plan.leaders.isEmpty then writeThrough(req.withBody(body))
              else inner(req.withBody(body)).through(interceptBatchLeaders(plan.leaders, plan.bypass, req.metadata))
            // Abort any uncompleted leader flights as soon as the upstream branch finishes so
            // intra-batch followers do not hang waiting for the outer bracket finalizer.
            if plan.leaders.isEmpty then raw
            else raw.onFinalize(abortLeaders(plan.leaders))
          }

        val liveStream: Stream[IO, ResponseFrame] =
          if plan.joined.isEmpty then upstreamStream.getOrElse(Stream.empty)
          else
            Stream.eval(Semaphore[IO](1)).flatMap { sem =>
              val leaderPart = upstreamStream.map(_.through(rpcObjectSyncPipe(sem))).toList
              val joinedPart = plan.joined.map { (wr, fill) =>
                val itemReq = req.withBody(RequestBody.single(wr))
                fill
                  .follow(
                    id = wr.id,
                    onFirstFrame = instruments.recordCoalesceJoined(wr.method, nameAttribute),
                    fallback = writeThrough(itemReq)
                  )
                  .through(rpcObjectSyncPipe(sem))
              }
              Stream.emits(leaderPart ++ joinedPart).parJoinUnbounded
            }

        lateHitStream ++ liveStream
      }

  /**
   * Spawns the upstream fetch on a detached supervised fiber so a leader client disconnect after
   * TTFB (or once followers have attached) does not abort live followers or cache population.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_fetch.c#L612 Varnish vbf_stp_fetchbody]]
   */
  private def startLeaderProducer(
      req: RPCRequest,
      wr: WireRequest,
      key: ResponseCache.Key,
      fill: StreamingFill
  ): IO[(Channel[IO, LeaderMsg], FiberIO[Unit])] =
    val maxBytes = cache.maxBytes
    val rem      = removeEntry(key, fill)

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
          def step(idx: Int, mode: PumpMode): Pull[IO, Nothing, PumpMode] =
            if idx >= chunk.size then Pull.pure(mode)
            else
              val frame = chunk(idx)
              mode match
                case PumpMode.Passthrough(false) =>
                  Pull.pure(mode)
                case PumpMode.Passthrough(true) =>
                  Pull
                    .eval(sendLeader(leaderChan, frame, alive = true))
                    .flatMap(a => step(idx + 1, PumpMode.Passthrough(a)))
                case PumpMode.Filling(alive) =>
                  frame match
                    case h: ResponseFrame.Header =>
                      Pull.eval(fill.append(h, maxBytes, wr.id)(rem)).flatMap { keepFilling =>
                        Pull.eval(sendLeader(leaderChan, h, alive)).flatMap { nextAlive =>
                          val nextMode =
                            if keepFilling then PumpMode.Filling(nextAlive) else PumpMode.Passthrough(nextAlive)
                          step(idx + 1, nextMode)
                        }
                      }

                    case b: ResponseFrame.Body =>
                      Pull.eval(fill.append(b, maxBytes, wr.id)(rem)).flatMap { keepFilling =>
                        Pull.eval(sendLeader(leaderChan, b, alive)).flatMap { nextAlive =>
                          val nextMode =
                            if keepFilling then PumpMode.Filling(nextAlive) else PumpMode.Passthrough(nextAlive)
                          step(idx + 1, nextMode)
                        }
                      }

                    case e: ResponseFrame.BodyEnd =>
                      val finishOp = fill.complete(e, maxBytes, wr.id, shouldStore)(
                        onComplete = (allBytes, ctx) => storeIfEnabled(key, allBytes, wr, ctx, e.metadata),
                        onRemove = rem
                      )
                      Pull.eval(finishOp *> sendLeader(leaderChan, e, alive)).flatMap { nextAlive =>
                        step(idx + 1, PumpMode.Passthrough(nextAlive))
                      }

                    case other =>
                      Pull.eval(fill.abort(rem) *> sendLeader(leaderChan, other, alive)).flatMap { nextAlive =>
                        step(idx + 1, PumpMode.Passthrough(nextAlive))
                      }

          step(0, PumpMode.Filling(leaderAlive)).flatMap:
            case PumpMode.Filling(nextAlive) => pumpFilling(rest, leaderChan, nextAlive)
            case PumpMode.Passthrough(true)  => pumpRaw(rest, leaderChan)
            case PumpMode.Passthrough(false) => Pull.done
        case None =>
          Pull.done

    Channel.bounded[IO, LeaderMsg](LeaderChannelCapacity).flatMap { leaderChan =>
      val producer =
        pumpFilling(inner(req), leaderChan, leaderAlive = true).stream.compile.drain
          .handleErrorWith { err =>
            fill.abort(rem) *> leaderChan.send(LeaderMsg.Error(err)).void
          }
          .guarantee(fill.abort(rem) *> leaderChan.close.void)

      spawn(producer).map((leaderChan, _))
    }

  /**
   * Routes upstream frames of a multi-item batch to their corresponding leader [[StreamingFill]]s
   * (live streaming for ID-first items, buffered-until-BodyEnd for ID-last items) and caches any
   * bypass items as well.
   */
  private def interceptBatchLeaders(
      leaders: List[BatchLeader],
      bypass: List[WireRequest],
      metadata: Map[String, String]
  ): Pipe[IO, ResponseFrame, ResponseFrame] =
    val maxBytes   = cache.maxBytes
    val leaderById = leaders.map(l => l.wr.id -> l).toMap
    val bypassById = bypass.map(wr => wr.id -> wr).toMap

    def go(s: Stream[IO, ResponseFrame], objState: BatchObjState): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty =>
          go(rest, objState)
        case Some((chunk, rest)) =>
          def step(idx: Int, cur: BatchObjState): Pull[IO, ResponseFrame, BatchObjState] =
            if idx >= chunk.size then Pull.pure(cur)
            else
              val frame                        = chunk(idx)
              val nextState: IO[BatchObjState] = frame match
                case h @ ResponseFrame.Header(hc, Some(ctx)) if StreamingFill.validBounds(ctx.from, ctx.to, hc.size) =>
                  leaderById.get(ctx.value) match
                    case Some(leader) =>
                      val rem = removeEntry(leader.key, leader.fill)
                      leader.fill.append(h, maxBytes, leader.wr.id)(rem).map { keepFilling =>
                        if keepFilling then BatchObjState.StreamingLeader(leader)
                        else BatchObjState.Passthrough
                      }
                    case None =>
                      if shouldStore && bypassById.contains(ctx.value) then
                        if hc.size.toLong > maxBytes then IO.pure(BatchObjState.Passthrough)
                        else IO.pure(BatchObjState.BufferingUnknown(Vector(h), hc.size.toLong, tooLarge = false))
                      else IO.pure(BatchObjState.Passthrough)

                case h: ResponseFrame.Header =>
                  // ID-last or split-ID: we cannot identify the target leader until BodyEnd.
                  if h.chunk.size.toLong > maxBytes then
                    IO.pure(BatchObjState.BufferingUnknown(Vector.empty, 0L, tooLarge = true))
                  else IO.pure(BatchObjState.BufferingUnknown(Vector(h), h.chunk.size.toLong, tooLarge = false))

                case b: ResponseFrame.Body =>
                  cur match
                    case BatchObjState.StreamingLeader(leader) =>
                      val rem = removeEntry(leader.key, leader.fill)
                      leader.fill.append(b, maxBytes, leader.wr.id)(rem).map { keepFilling =>
                        if keepFilling then cur else BatchObjState.Passthrough
                      }
                    case BatchObjState.BufferingUnknown(frames, bytes, tooLarge) =>
                      val nextBytes = bytes + b.chunk.size
                      if tooLarge || nextBytes > maxBytes then
                        IO.pure(BatchObjState.BufferingUnknown(Vector.empty, 0L, tooLarge = true))
                      else IO.pure(BatchObjState.BufferingUnknown(frames :+ b, nextBytes, tooLarge = false))
                    case _ =>
                      IO.pure(cur)

                case e: ResponseFrame.BodyEnd =>
                  val finish: IO[Unit] = cur match
                    case BatchObjState.StreamingLeader(leader) =>
                      val rem = removeEntry(leader.key, leader.fill)
                      leader.fill.complete(e, maxBytes, leader.wr.id, shouldStore)(
                        onComplete =
                          (allBytes, ctx) => storeIfEnabled(leader.key, allBytes, leader.wr, ctx, e.metadata),
                        onRemove = rem
                      )
                    case BatchObjState.BufferingUnknown(frames, bytes, tooLarge) =>
                      val total = bytes + e.chunk.size
                      e.id match
                        case Some(ctx) =>
                          leaderById.get(ctx.value) match
                            case Some(leader) =>
                              val rem = removeEntry(leader.key, leader.fill)
                              if tooLarge || total > maxBytes then leader.fill.abort(rem)
                              else
                                leader.fill.completeAll(frames, e, total, maxBytes, leader.wr.id, shouldStore)(
                                  onComplete = (allBytes, validCtx) =>
                                    storeIfEnabled(leader.key, allBytes, leader.wr, validCtx, e.metadata),
                                  onRemove = rem
                                )
                            case None =>
                              if shouldStore && !tooLarge && total <= maxBytes then
                                bypassById.get(ctx.value) match
                                  case Some(wr) =>
                                    val allBytes = (frames :+ e).foldLeft(Chunk.empty[Byte])(_ ++ _.bytes).toArray
                                    storeIfEnabled(keyFor(wr, metadata), allBytes, wr, ctx, e.metadata)
                                  case None => IO.unit
                              else IO.unit
                        case None => IO.unit
                    case BatchObjState.Idle =>
                      // Standalone BodyEnd frame (no preceding Header frame).
                      val total = e.chunk.size.toLong
                      e.id match
                        case Some(ctx) =>
                          leaderById.get(ctx.value) match
                            case Some(leader) =>
                              val rem = removeEntry(leader.key, leader.fill)
                              if total > maxBytes then leader.fill.abort(rem)
                              else
                                leader.fill.completeAll(Vector.empty, e, total, maxBytes, leader.wr.id, shouldStore)(
                                  onComplete = (allBytes, validCtx) =>
                                    storeIfEnabled(leader.key, allBytes, leader.wr, validCtx, e.metadata),
                                  onRemove = rem
                                )
                            case None =>
                              if shouldStore && total <= maxBytes then
                                bypassById.get(ctx.value) match
                                  case Some(wr) =>
                                    storeIfEnabled(keyFor(wr, metadata), e.bytes.toArray, wr, ctx, e.metadata)
                                  case None => IO.unit
                              else IO.unit
                        case None => IO.unit
                    case BatchObjState.Passthrough => IO.unit
                  finish.as(BatchObjState.Idle)

                case errEnd: ResponseFrame.ErrorBodyEnd =>
                  val abortLeader = cur match
                    case BatchObjState.StreamingLeader(leader) =>
                      leader.fill.abort(removeEntry(leader.key, leader.fill))
                    case _ =>
                      errEnd.id.flatMap(ctx => leaderById.get(ctx.value)).traverse_ { leader =>
                        leader.fill.abort(removeEntry(leader.key, leader.fill))
                      }
                  abortLeader.as(BatchObjState.Idle)

                case _ =>
                  cur match
                    case BatchObjState.StreamingLeader(leader) =>
                      leader.fill.abort(removeEntry(leader.key, leader.fill)).as(BatchObjState.Passthrough)
                    case _ =>
                      IO.pure(BatchObjState.Passthrough)

              Pull.eval(nextState).flatMap(ns => step(idx + 1, ns))

          step(0, objState).flatMap(nextObjState => Pull.output(chunk) >> go(rest, nextObjState))
        case None => Pull.done

    s => go(s, BatchObjState.Idle).stream

  /**
   * Accumulate frame bytes per response object up to `cache.maxBytes`; on BodyEnd, store the flat
   * chunk in the cache keyed by the corresponding miss request. Responses exceeding `cache.maxBytes`
   * drop the accumulator immediately and keep streaming without caching.
   */
  private def intercept(
      missByID: Map[RequestID, WireRequest],
      metadata: Map[String, String]
  ): Pipe[IO, ResponseFrame, ResponseFrame] =
    if !shouldStore then identity
    else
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
                            storeIfEnabled(keyFor(wr, metadata), allBytes.toArray, wr, ctx, e.metadata)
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

  private enum SingleAcquisition:
    case CacheHit(entry: ResponseCache.Entry)
    case Leader(fill: StreamingFill, leaderChan: Channel[IO, LeaderMsg], fiber: FiberIO[Unit])
    case Joined(fill: StreamingFill)
    case Fallback

  private final case class BatchLeader(wr: WireRequest, key: ResponseCache.Key, fill: StreamingFill)

  private final case class BatchPlan(
      leaders: List[BatchLeader],
      bypass: List[WireRequest],
      joined: List[(WireRequest, StreamingFill)],
      lateHits: List[(WireRequest, ResponseCache.Entry)]
  )

  private enum BatchObjState:
    case Idle
    case StreamingLeader(leader: BatchLeader)
    case BufferingUnknown(frames: Vector[ResponseFrame], bytes: Long, tooLarge: Boolean)
    case Passthrough

  private enum PumpMode:
    case Filling(leaderAlive: Boolean)
    case Passthrough(leaderAlive: Boolean)

  def resource(
      inner: Remote,
      cache: ResponseCache,
      ttl: FiniteDuration,
      name: String,
      instruments: Instruments = Instruments.noop
  ): Resource[IO, Cached] =
    Supervisor[IO](await = false).map(sup => new Cached(inner, cache, ttl, name, instruments, Some(sup)))
