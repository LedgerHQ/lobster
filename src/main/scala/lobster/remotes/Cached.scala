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
import cats.effect.Resource.ExitCase
import cats.effect.std.Semaphore
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import java.io.IOException
import java.util.concurrent.ConcurrentHashMap
import lobster.cache.InFlightEntry
import lobster.cache.ResponseCache
import org.typelevel.otel4s.Attribute
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration

/**
 * Wraps an inner [[Remote]], serving recent successful responses from a process-wide cache and
 * coalescing concurrent identical HTTP misses via [[InFlightEntry]]:
 *   - Cache hits are served directly from Caffeine with caller `id` spliced (zero JSON re-parsing).
 *   - On concurrent HTTP misses, one supervised upstream producer populates a shared
 *     [[InFlightEntry]] while all callers (initiating client and followers alike) read uniformly
 *     via [[InFlightEntry.subscribe]].
 *   - Setting `ttl <= 0` skips Caffeine storage and acts as pure in-flight request deduplication.
 */
class Cached private (
    inner: Remote,
    cache: ResponseCache,
    ttl: FiniteDuration,
    name: String,
    instruments: Instruments,
    supervisor: Supervisor[IO]
) extends Remote:

  import Cached.*

  private val nodeId: Int          = System.identityHashCode(this)
  private val nameAttribute        = Attribute("remote.name", name)
  private val inFlight             = new ConcurrentHashMap[ResponseCache.Key, InFlightEntry]()
  private val shouldStore: Boolean = ttl > Duration.Zero

  private def keyFor(wr: WireRequest, metadata: Map[String, String]): ResponseCache.Key =
    ResponseCache.Key(nodeId, wr.method.value, wr.params, metadata)

  private def removeEntry(key: ResponseCache.Key, entry: InFlightEntry): IO[Unit] =
    IO.delay(inFlight.remove(key, entry)).void

  private def recheckCache(key: ResponseCache.Key): IO[Option[ResponseCache.Entry]] =
    if shouldStore then cache.get(key) else IO.pure(None)

  private def storeIfEnabled(
      key: ResponseCache.Key,
      bytes: Array[Byte],
      wr: WireRequest,
      ctx: IDContext,
      metadata: Option[Chunk[Byte]]
  ): IO[Unit] =
    if shouldStore && ctx.isValidFor(bytes.length) then cache.put(key, bytes, wr.id, (ctx.from, ctx.to), ttl, metadata)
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
      val wr = missList.head
      handleSingleMiss(req.withBody(RequestBody.single(wr)), wr, keyFor(wr, req.metadata))
    else handleBatchMisses(req, missList)

  /**
   * Acquires a per-key reservation or follower subscription inside a `Resource`, guaranteeing full
   * unwind if a subsequent cache recheck or sibling batch acquisition fails or is canceled.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_hash.c#L429 Varnish HSH_Lookup (busy objcore)]]
   */
  private def acquireSlot(key: ResponseCache.Key, wr: WireRequest): Resource[IO, Slot] =
    def joinExisting(existing: InFlightEntry): Resource[IO, Slot] =
      existing.subscribeResource(removeEntry(key, existing)).flatMap {
        case true =>
          Resource.pure(Slot.Follower(existing, wr))
        case false =>
          Resource.eval(recheckCache(key)).map {
            case Some(entry) => Slot.CacheHit(entry, wr)
            case None        => Slot.Fallback(wr)
          }
      }

    Resource.eval(IO.delay(inFlight.get(key))).flatMap {
      case existing if existing != null =>
        joinExisting(existing)
      case null =>
        Resource
          .makeCase(
            for
              fresh     <- InFlightEntry.create(wr.id, cache.maxBytes, shouldStore)
              handedOff <- Ref.of[IO, Boolean](false)
            yield (fresh, handedOff)
          ) { case (fresh, handedOff) -> exit =>
            handedOff.get.flatMap { started =>
              if started then IO.unit
              else
                val rem = removeEntry(key, fresh)
                exit match
                  case ExitCase.Errored(err) => fresh.fail(Some(err), rem)
                  case _                     => fresh.fail(None, rem)
            }
          }
          .flatMap { case (fresh, handedOff) =>
            val rem = removeEntry(key, fresh)
            // Acquire the leader's subscriber slot before publishing to `inFlight` so a follower
            // joining and canceling during `recheckCache` cannot drop subscriber count to 0 and
            // abort the leader's reservation.
            fresh.subscribeResource(rem).flatMap { _ =>
              Resource.eval(IO.delay(inFlight.putIfAbsent(key, fresh))).flatMap {
                case prev if prev != null =>
                  Resource.eval(handedOff.set(true)) *> joinExisting(prev)
                case null =>
                  Resource.eval(recheckCache(key)).flatMap {
                    case Some(entry) =>
                      Resource
                        .eval(fresh.completeFromCache(entry, rem) *> handedOff.set(true))
                        .as(Slot.CacheHit(entry, wr))
                    case None =>
                      Resource.pure(Slot.Leader(fresh, key, wr, handedOff))
                  }
              }
            }
          }
    }

  private def handleSingleMiss(
      singleReq: RPCRequest,
      wr: WireRequest,
      key: ResponseCache.Key
  ): Stream[IO, ResponseFrame] =
    Stream.resource(acquireSlot(key, wr)).flatMap {
      case Slot.Leader(entry, k, w, handedOff) =>
        val rem     = removeEntry(k, entry)
        val onStore =
          (bytes: Array[Byte], ctx: IDContext, meta: Option[Chunk[Byte]]) => storeIfEnabled(k, bytes, w, ctx, meta)
        val start =
          IO.uncancelable { _ =>
            InFlightEntry.runProducer(entry, inner(singleReq), supervisor, onStore, rem) *>
              handedOff.set(true)
          }
        Stream.exec(start) ++
          entry.subscribe(w.id, isInitiator = true, onFirstFrame = IO.unit, fallback = Stream.empty)

      case Slot.Follower(entry, w) =>
        entry.subscribe(
          id = w.id,
          isInitiator = false,
          onFirstFrame = instruments.recordCoalesceJoined(w.method, nameAttribute),
          fallback = writeThrough(singleReq)
        )

      case Slot.CacheHit(entry, w) =>
        Stream.exec(instruments.recordCoalesceJoined(w.method, nameAttribute)) ++
          Stream.chunk(ResponseFrame.withId(entry.bytes, entry.bounds, w.id, entry.metadata))

      case Slot.Fallback(_) =>
        writeThrough(singleReq)
    }

  private def handleBatchMisses(req: RPCRequest, missList: NonEmptyList[WireRequest]): Stream[IO, ResponseFrame] =
    val items = missList.toList
    // Duplicate JSON-RPC IDs within the same batch make response-to-request correlation ambiguous;
    // bypass coalescing for the batch and let writeThrough filter out duplicate IDs from caching.
    if items.map(_.id).distinct.size != items.size then writeThrough(req.withBody(RequestBody.multiple(missList)))
    else
      val acquireAll: Resource[IO, List[Slot]] =
        items.traverse(wr => acquireSlot(keyFor(wr, req.metadata), wr))

      Stream.resource(acquireAll).flatMap { slots =>
        val leaders   = slots.collect { case l: Slot.Leader => l }
        val fallbacks = slots.collect { case f: Slot.Fallback => f }

        val acquirePrivate: Resource[IO, Map[RequestID, InFlightEntry]] =
          fallbacks
            .traverse { f =>
              Resource
                .eval(InFlightEntry.create(f.wr.id, cache.maxBytes, shouldStore))
                .flatTap(_.subscribeResource(IO.unit))
                .map(f.wr.id -> _)
            }
            .map(_.toMap)

        Stream.resource(acquirePrivate).flatMap { privateMap =>
          val startUpstream: IO[Unit] =
            val upstreamWrs = leaders.map(_.wr) ++ fallbacks.map(_.wr)
            NonEmptyList.fromList(upstreamWrs) match
              case None      => IO.unit
              case Some(nel) =>
                val allTargets =
                  leaders.map(l => l.wr.id -> BatchTarget(l.wr, l.key, l.entry, shared = true)).toMap ++
                    fallbacks.map(f =>
                      f.wr.id -> BatchTarget(f.wr, keyFor(f.wr, req.metadata), privateMap(f.wr.id), shared = false)
                    )
                val body = if nel.tail.isEmpty then RequestBody.single(nel.head) else RequestBody.multiple(nel)
                IO.uncancelable { _ =>
                  startBatchProducer(inner(req.withBody(body)), allTargets) *>
                    leaders.traverse_(_.handedOff.set(true))
                }

          val itemStreams: List[Stream[IO, ResponseFrame]] = slots.map {
            case Slot.Leader(entry, _, w, _) =>
              entry.subscribe(w.id, isInitiator = true, onFirstFrame = IO.unit, fallback = Stream.empty)

            case Slot.Follower(entry, w) =>
              val itemReq = req.withBody(RequestBody.single(w))
              entry.subscribe(
                id = w.id,
                isInitiator = false,
                onFirstFrame = instruments.recordCoalesceJoined(w.method, nameAttribute),
                fallback = writeThrough(itemReq)
              )

            case Slot.CacheHit(entry, w) =>
              Stream.exec(instruments.recordCoalesceJoined(w.method, nameAttribute)) ++
                Stream.chunk(ResponseFrame.withId(entry.bytes, entry.bounds, w.id, entry.metadata))

            case Slot.Fallback(w) =>
              privateMap(w.id).subscribe(w.id, isInitiator = true, onFirstFrame = IO.unit, fallback = Stream.empty)
          }

          val merged = itemStreams match
            case Nil      => Stream.empty
            case s :: Nil => s
            case many     =>
              Stream.eval(Semaphore[IO](1)).flatMap { sem =>
                Stream.emits(many.map(_.through(rpcObjectSyncPipe(sem)))).parJoinUnbounded
              }

          Stream.exec(startUpstream) ++ merged
        }
      }

  /**
   * Runs a multi-item upstream batch on the [[Supervisor]] independently of the initiating
   * client's output stream, routing each object's frames into its target [[InFlightEntry]].
   * Cancels the upstream batch fiber if every target is stopped/aborted with zero remaining
   * subscribers before completing.
   */
  private def startBatchProducer(
      upstream: Stream[IO, ResponseFrame],
      targetsById: Map[RequestID, BatchTarget]
  ): IO[Unit] =
    def removeTarget(t: BatchTarget): IO[Unit] =
      if t.shared then removeEntry(t.key, t.entry) else IO.unit

    def storeTarget(t: BatchTarget): (Array[Byte], IDContext, Option[Chunk[Byte]]) => IO[Unit] =
      (bytes, ctx, meta) => storeIfEnabled(t.key, bytes, t.wr, ctx, meta)

    def failAll(err: Option[Throwable]): IO[Unit] =
      targetsById.values.toList.traverse_(t => t.entry.fail(err, removeTarget(t)))

    def route(
        s: Stream[IO, ResponseFrame],
        objState: BatchObjState,
        markDone: Map[RequestID, IO[Unit]]
    ): Pull[IO, Nothing, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty => route(rest, objState, markDone)
        case Some((chunk, rest))                  =>
          def step(idx: Int, cur: BatchObjState): Pull[IO, Nothing, BatchObjState] =
            if idx >= chunk.size then Pull.pure(cur)
            else
              val frame                        = chunk(idx)
              val nextState: IO[BatchObjState] = frame match
                case h @ ResponseFrame.Header(hc, Some(ctx)) if ctx.isValidFor(hc.size) =>
                  targetsById.get(ctx.value) match
                    case Some(target) =>
                      target.entry.append(h, removeTarget(target)).flatMap { keepGoing =>
                        if keepGoing then IO.pure(BatchObjState.StreamingTarget(target))
                        else markDone.getOrElse(target.wr.id, IO.unit).as(BatchObjState.Passthrough)
                      }
                    case None =>
                      IO.pure(BatchObjState.Passthrough)

                case h: ResponseFrame.Header =>
                  IO.pure(BatchObjState.BufferingUnknown(Vector(h), h.chunk.size.toLong))

                case b: ResponseFrame.Body =>
                  cur match
                    case BatchObjState.StreamingTarget(target) =>
                      target.entry.append(b, removeTarget(target)).flatMap { keepGoing =>
                        if keepGoing then IO.pure(cur)
                        else markDone.getOrElse(target.wr.id, IO.unit).as(BatchObjState.Passthrough)
                      }
                    case BatchObjState.BufferingUnknown(frames, bytes) =>
                      IO.pure(BatchObjState.BufferingUnknown(frames :+ b, bytes + b.chunk.size))
                    case _ =>
                      IO.pure(cur)

                case e: ResponseFrame.BodyEnd =>
                  val finish: IO[Unit] = cur match
                    case BatchObjState.StreamingTarget(target) =>
                      target.entry.complete(e, storeTarget(target), removeTarget(target)) *>
                        markDone.getOrElse(target.wr.id, IO.unit)
                    case BatchObjState.BufferingUnknown(frames, bytes) =>
                      e.id.flatMap(ctx => targetsById.get(ctx.value)).traverse_ { target =>
                        target.entry.completeAll(
                          frames,
                          e,
                          bytes + e.chunk.size,
                          storeTarget(target),
                          removeTarget(target)
                        ) *> markDone.getOrElse(target.wr.id, IO.unit)
                      }
                    case BatchObjState.Idle =>
                      e.id.flatMap(ctx => targetsById.get(ctx.value)).traverse_ { target =>
                        target.entry.completeAll(
                          Vector.empty,
                          e,
                          e.chunk.size.toLong,
                          storeTarget(target),
                          removeTarget(target)
                        ) *> markDone.getOrElse(target.wr.id, IO.unit)
                      }
                    case BatchObjState.Passthrough =>
                      IO.unit
                  finish.as(BatchObjState.Idle)

                case errEnd: ResponseFrame.ErrorBodyEnd =>
                  val finish: IO[Unit] = cur match
                    case BatchObjState.StreamingTarget(target) =>
                      target.entry.completeError(errEnd, removeTarget(target)) *>
                        markDone.getOrElse(target.wr.id, IO.unit)
                    case BatchObjState.BufferingUnknown(frames, _) =>
                      errEnd.id.flatMap(ctx => targetsById.get(ctx.value)).traverse_ { target =>
                        frames.traverse_(f => target.entry.append(f, removeTarget(target))) *>
                          target.entry.completeError(errEnd, removeTarget(target)) *>
                          markDone.getOrElse(target.wr.id, IO.unit)
                      }
                    case _ =>
                      errEnd.id.flatMap(ctx => targetsById.get(ctx.value)).traverse_ { target =>
                        target.entry.completeError(errEnd, removeTarget(target)) *>
                          markDone.getOrElse(target.wr.id, IO.unit)
                      }
                  finish.as(BatchObjState.Idle)

                case errFrame =>
                  cur match
                    case BatchObjState.StreamingTarget(target) =>
                      target.entry.append(errFrame, removeTarget(target)).flatMap { keepGoing =>
                        if keepGoing then IO.pure(cur)
                        else markDone.getOrElse(target.wr.id, IO.unit).as(BatchObjState.Passthrough)
                      }
                    case BatchObjState.BufferingUnknown(frames, bytes) =>
                      IO.pure(BatchObjState.BufferingUnknown(frames :+ errFrame, bytes + errFrame.byteSize))
                    case BatchObjState.Idle =>
                      IO.pure(BatchObjState.BufferingUnknown(Vector(errFrame), errFrame.byteSize.toLong))
                    case BatchObjState.Passthrough =>
                      IO.pure(BatchObjState.Passthrough)

              Pull.eval(nextState).flatMap(ns => step(idx + 1, ns))

          step(0, objState).flatMap(nextObjState => route(rest, nextObjState, markDone))
        case None => Pull.done

    for
      remaining <- Ref.of[IO, Int](targetsById.size)
      fiberRef  <- Ref.of[IO, Option[FiberIO[Unit]]](None)
      hooks     <- targetsById.keys.toList.traverse { id =>
        Ref.of[IO, Boolean](false).map { stopped =>
          def decrement(cancelIfZero: Boolean): IO[Unit] =
            stopped.getAndSet(true).flatMap { already =>
              if already then IO.unit
              else
                remaining.modify(n => (n - 1, n - 1 == 0)).flatMap { allDone =>
                  IO.whenA(allDone && cancelIfZero)(fiberRef.get.flatMap(_.traverse_(_.cancel)))
                }
            }
          // `markDone` runs on the producer fiber itself (must never self-cancel);
          // `markAborted` runs on subscriber fibers when unsubscribing with 0 remaining subscribers.
          (id -> decrement(cancelIfZero = false), id -> decrement(cancelIfZero = true))
        }
      }
      markDoneMap    = hooks.map(_._1).toMap
      markAbortedMap = hooks.map(_._2).toMap
      program        =
        (route(upstream, BatchObjState.Idle, markDoneMap).stream.compile.drain *>
          failAll(Some(new IOException("upstream batch stream ended without BodyEnd"))))
          .handleErrorWith(err => failAll(Some(err)))
          .guarantee(failAll(None))
      fiber <- supervisor.supervise(program)
      _     <- fiberRef.set(Some(fiber))
      _     <- targetsById.toList.traverse_ { case (id, t) =>
        t.entry.attachCancel(markAbortedMap(id))
      }
    yield ()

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

  private enum Slot:
    case Leader(entry: InFlightEntry, key: ResponseCache.Key, wr: WireRequest, handedOff: Ref[IO, Boolean])
    case Follower(entry: InFlightEntry, wr: WireRequest)
    case CacheHit(entry: ResponseCache.Entry, wr: WireRequest)
    case Fallback(wr: WireRequest)

  private final case class BatchTarget(wr: WireRequest, key: ResponseCache.Key, entry: InFlightEntry, shared: Boolean)

  private enum BatchObjState:
    case Idle
    case StreamingTarget(target: BatchTarget)
    case BufferingUnknown(frames: Vector[ResponseFrame], bytes: Long)
    case Passthrough

  def resource(
      inner: Remote,
      cache: ResponseCache,
      ttl: FiniteDuration,
      name: String,
      instruments: Instruments = Instruments.noop
  ): Resource[IO, Cached] =
    Supervisor[IO](await = false).map(sup => new Cached(inner, cache, ttl, name, instruments, sup))
