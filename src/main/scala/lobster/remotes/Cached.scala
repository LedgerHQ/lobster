// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import _root_.scribe.cats.io.*
import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Resource
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pipe
import fs2.Stream
import lobster.cache.FlightRouter
import lobster.cache.RemoteStore
import lobster.cache.ResponseCache
import lobster.core.ReplayTopic
import lobster.core.Singleflight
import lobster.core.Singleflight.Result
import org.typelevel.otel4s.Attribute
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration

/**
 * Wraps an inner [[Remote]], serving recent successful responses from a [[ResponseCache]] and coalescing
 * concurrent identical HTTP misses via [[Singleflight]]:
 *   - Cache hits are served directly from the cache with caller `id` spliced (zero JSON re-parsing).
 *   - On concurrent HTTP misses, one supervised upstream producer streams frames into a shared
 *     [[Singleflight]] flight while every caller reads uniformly through [[ResponseFrame.rewriteId]].
 *   - Setting `ttl <= 0` skips the storage and acts as pure in-flight request deduplication.
 */
class Cached private (
    inner: Remote,
    private[lobster] val cache: ResponseCache,
    ttl: FiniteDuration,
    name: String,
    instruments: Instruments,
    singleflight: Singleflight[ResponseCache.Key, RequestID, ResponseFrame]
) extends Remote:

  import Cached.*

  private val nameAttribute           = Attribute("remote.name", name)
  private val readsCostACall: Boolean = cache match
    case _: RemoteStore => true
    case _              => false

  private val shouldStore: Boolean = ttl > Duration.Zero

  private def readCache(keys: List[ResponseCache.Key]): IO[Map[ResponseCache.Key, ResponseCache.Entry]] =
    if shouldStore then
      cache
        .getAll(keys)
        .handleErrorWith(err =>
          warn(s"[cache $name] read failed, going upstream: ${err.getClass.getSimpleName}: ${err.getMessage}")
            .as(Map.empty)
        )
    else IO.pure(Map.empty)

  private def keyFor(wr: WireRequest, metadata: Map[String, String]): ResponseCache.Key =
    ResponseCache.Key(name, wr.method.value, wr.params, metadata)

  private def storeIfEnabled(
      key: ResponseCache.Key,
      bytes: Array[Byte],
      ctx: IDContext.Found,
      metadata: Option[Chunk[Byte]]
  ): IO[Unit] =
    if shouldStore && ctx.isValidFor(bytes.length) then cache.put(key, bytes, (ctx.from, ctx.to), ttl, metadata)
    else IO.unit

  private def writeThrough(req: RPCRequest): Stream[IO, ResponseFrame] =
    val missByID = req.body.values.toList.groupBy(_.id).collect { case (id, List(wr)) => id -> wr }
    inner(req).through(intercept(missByID, req.metadata))

  // Reading a store costs a call, so identical requests join first and share it. Memory is free, so hits go first.
  // A request for the store of another `Cache` is not for this one.
  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    if req.store.isDefined then inner(req)
    else if readsCostACall && req.transport == Transport.Http && hasUniqueIds(req.body.toList) then
      handleHttpMisses(req, req.body.values)
    else readThenForward(req)

  private def readThenForward(req: RPCRequest): Stream[IO, ResponseFrame] =
    val lookups = req.body.values.toList.map(wr => wr -> keyFor(wr, req.metadata))
    Stream
      .eval(readCache(lookups.map((_, key) => key)))
      .flatMap { entries =>
        val (hits, misses) = lookups.partitionMap((wr, key) => entries.get(key).map(wr -> _).toLeft(wr))

        val recordHits = Stream.exec(
          instruments.recordCacheOutcome(hits.map((wr, _) => wr), CacheOutcome.Hit, nameAttribute)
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
              hitStream ++
                Stream.exec(instruments.recordCacheOutcome(misses, CacheOutcome.Miss, nameAttribute)) ++
                writeThrough(req.withBody(missBody))

        recordHits ++ responses
      }

  private def handleHttpMisses(req: RPCRequest, missList: NonEmptyList[WireRequest]): Stream[IO, ResponseFrame] =
    val items = missList.toList
    // Duplicate JSON-RPC IDs within the same batch make response-to-request correlation ambiguous;
    // bypass coalescing for the batch and let writeThrough filter out duplicate IDs from caching.
    if !hasUniqueIds(items) then
      val batchReq = if missList.size == req.body.values.size then req else req.withBody(RequestBody.multiple(missList))
      Stream.exec(instruments.recordCacheOutcome(items, CacheOutcome.Miss, nameAttribute)) ++ writeThrough(batchReq)
    else
      def reqFor(wrs: NonEmptyList[WireRequest]): RPCRequest =
        if wrs.tail.isEmpty then
          if req.body.shape == Shape.Single then req else req.withBody(RequestBody.single(wrs.head))
        else req.withBody(RequestBody.multiple(wrs))

      val byId                        = items.map(wr => wr.id -> wr).toMap
      val keyById                     = items.map(wr => wr.id -> keyFor(wr, req.metadata)).toMap
      val store: FlightRouter.StoreFn = (id, bytes, ctx, meta) => storeIfEnabled(keyById(id), bytes, ctx, meta)

      Stream
        .resource(
          singleflight.run(items.map(wr => Singleflight.Request(keyById(wr.id), wr.id))) { jobs =>
            readCache(jobs.toList.map(_.key))
              .flatMap(entries =>
                jobs.traverse { job =>
                  entries.get(job.key) match
                    case Some(entry) if IDContext.validBounds(entry.bounds._1, entry.bounds._2, entry.bytes.length) =>
                      val frames = ResponseFrame.withId(entry.bytes, entry.bounds, job.meta, entry.metadata).toList
                      (instruments.recordCacheOutcome(byId(job.meta).method, CacheOutcome.Hit, nameAttribute) *>
                        frames.traverse_(job.writer.publish) *> job.writer.complete).as(None)
                    case _ =>
                      instruments
                        .recordCacheOutcome(byId(job.meta).method, CacheOutcome.Miss, nameAttribute)
                        .as(Some(FlightRouter.Target(job.meta, job.writer)))
                }
              )
              .flatMap { maybeTargets =>
                NonEmptyList.fromList(maybeTargets.toList.flatten) match
                  case None          => IO.unit
                  case Some(targets) =>
                    IO.defer(
                      FlightRouter
                        .route(targets, inner(reqFor(targets.map(t => byId(t.id)))), cache.maxBytes, shouldStore, store)
                    )
              }
              .handleErrorWith(err => jobs.traverse_(_.writer.fail(err).attempt.void))
          }
        )
        .flatMap { results =>
          val itemStreams: List[Stream[IO, ResponseFrame]] = items.zip(results).map {
            case (_, Result.Fill(stream))               => stream
            case (w, Result.Joined(expectedId, stream)) => joinedStream(w, expectedId, stream)
            case (w, Result.Bypass)                     =>
              val key = keyById(w.id)
              Stream.eval(readCache(List(key))).flatMap { entries =>
                entries.get(key) match
                  case Some(entry) => coalescedHitStream(w, entry)
                  case None        =>
                    Stream.exec(instruments.recordCacheOutcome(w.method, CacheOutcome.Miss, nameAttribute)) ++
                      writeThrough(reqFor(NonEmptyList.one(w)))
              }
          }

          itemStreams match
            case Nil      => Stream.empty
            case s :: Nil => s
            case many     =>
              Stream.eval(Semaphore[IO](1)).flatMap { sem =>
                Stream.emits(many.map(_.through(rpcObjectSyncPipe(sem)))).parJoinUnbounded
              }
        }

  private def joinedStream(
      wr: WireRequest,
      expectedId: RequestID,
      stream: Stream[IO, ResponseFrame]
  ): Stream[IO, ResponseFrame] =
    Stream.exec(instruments.recordCacheOutcome(wr.method, CacheOutcome.Coalesced, nameAttribute)) ++
      stream.through(ResponseFrame.rewriteId(expectedId, wr.id))

  private def coalescedHitStream(wr: WireRequest, entry: ResponseCache.Entry): Stream[IO, ResponseFrame] =
    Stream.exec(instruments.recordCacheOutcome(wr.method, CacheOutcome.Coalesced, nameAttribute)) ++
      Stream.chunk(ResponseFrame.withId(entry.bytes, entry.bounds, wr.id, entry.metadata))

  /**
   * Accumulate frame bytes per response object up to `cache.maxBytes`; on BodyEnd, store the flat
   * chunk in the cache keyed by the corresponding miss request.
   */
  private def intercept(
      missByID: Map[RequestID, WireRequest],
      metadata: Map[String, String]
  ): Pipe[IO, ResponseFrame, ResponseFrame] =
    if !shouldStore then identity
    else
      val maxBytes = cache.maxBytes
      _.mapAccumulate(InterceptAcc.Empty) { (acc, frame) =>
        stepIntercept(acc, frame, maxBytes)
      }.evalMap { case (_, (frame, toStore)) =>
        toStore
          .traverse_ { case (bytes, end) =>
            end.id match
              case ctx: IDContext.Found =>
                missByID.get(ctx.value).traverse_ { wr =>
                  storeIfEnabled(keyFor(wr, metadata), bytes, ctx, end.metadata).attempt.void
                }
              case IDContext.Absent => IO.unit
          }
          .as(frame)
      }

  override def healthCheck: Check = inner.healthCheck

  override def dependencies: Map[String, Remote] = Map("cached" -> inner) ++ cache.remote.map("store" -> _)

object Cached:

  private def hasUniqueIds(calls: List[WireRequest]): Boolean =
    calls.sizeIs == 1 || calls.map(_.id).distinct.sizeCompare(calls) == 0

  /**
   * The successful responses, each in one piece. Leaves out those over `maxBytes`.
   */
  private[lobster] def completeResponses(
      maxBytes: Long
  ): Pipe[IO, ResponseFrame, (Array[Byte], ResponseFrame.BodyEnd)] =
    _.mapAccumulate(InterceptAcc.Empty)(stepIntercept(_, _, maxBytes))
      .map { case (_, (_, response)) => response }
      .unNone

  private final case class InterceptAcc(acc: Chunk[Byte], tooLarge: Boolean)
  private object InterceptAcc:
    val Empty: InterceptAcc = InterceptAcc(Chunk.empty, tooLarge = false)

  private def stepIntercept(
      st: InterceptAcc,
      frame: ResponseFrame,
      maxBytes: Long
  ): (InterceptAcc, (ResponseFrame, Option[(Array[Byte], ResponseFrame.BodyEnd)])) =
    frame match
      case h: ResponseFrame.Header =>
        if h.chunk.size.toLong > maxBytes then (InterceptAcc(Chunk.empty, true), (frame, None))
        else (InterceptAcc(h.chunk, false), (frame, None))
      case b: ResponseFrame.Body =>
        if st.tooLarge || st.acc.size.toLong + b.chunk.size > maxBytes then
          (InterceptAcc(Chunk.empty, true), (frame, None))
        else (InterceptAcc(st.acc ++ b.chunk, false), (frame, None))
      case e: ResponseFrame.BodyEnd =>
        val toStore =
          if st.tooLarge || st.acc.size.toLong + e.chunk.size > maxBytes then None
          else Some(((st.acc ++ e.chunk).toArray, e))
        (InterceptAcc.Empty, (frame, toStore))
      case _ =>
        (InterceptAcc.Empty, (frame, None))

  def resource(
      inner: Remote,
      cache: ResponseCache,
      ttl: FiniteDuration,
      name: String,
      instruments: Instruments = Instruments.noop
  ): Resource[IO, Cached] =
    Singleflight
      .resource[ResponseCache.Key, RequestID, ResponseFrame](ReplayTopic.create[ResponseFrame])
      .map(sf => new Cached(inner, cache, ttl, name, instruments, sf))
