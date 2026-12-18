// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Resource
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pipe
import fs2.Stream
import java.util.concurrent.atomic.AtomicInteger
import lobster.cache.FlightRouter
import lobster.cache.ResponseCache
import lobster.core.ReplayTopic
import lobster.core.Singleflight
import lobster.core.Singleflight.Result
import org.typelevel.otel4s.Attribute
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration

/**
 * Wraps an inner [[Remote]], serving recent successful responses from Caffeine and coalescing
 * concurrent identical HTTP misses via [[Singleflight]]:
 *   - Cache hits are served directly from Caffeine with caller `id` spliced (zero JSON re-parsing).
 *   - On concurrent HTTP misses, one supervised upstream producer streams frames into a shared
 *     [[Singleflight]] flight while every caller reads uniformly through [[ResponseFrame.rewriteId]].
 *   - Setting `ttl <= 0` skips Caffeine storage and acts as pure in-flight request deduplication.
 */
class Cached private (
    inner: Remote,
    cache: ResponseCache,
    ttl: FiniteDuration,
    name: String,
    instruments: Instruments,
    singleflight: Singleflight[ResponseCache.Key, RequestID, ResponseCache.Entry, ResponseFrame]
) extends Remote:

  import Cached.*

  private val nodeId: Int          = Cached.nextNodeId.incrementAndGet()
  private val nameAttribute        = Attribute("remote.name", name)
  private val shouldStore: Boolean = ttl > Duration.Zero

  private def keyFor(wr: WireRequest, metadata: Map[String, String]): ResponseCache.Key =
    ResponseCache.Key(nodeId, wr.method.value, wr.params, metadata)

  private def storeIfEnabled(
      key: ResponseCache.Key,
      bytes: Array[Byte],
      wr: WireRequest,
      ctx: IDContext,
      metadata: Option[Chunk[Byte]]
  ): IO[Unit] =
    if shouldStore && ctx.isValidFor(bytes.length) then cache.put(key, bytes, wr.id, (ctx.from, ctx.to), ttl, metadata)
    else IO.unit

  private val storeTarget: FlightRouter.StoreFn = (t, bytes, ctx, meta) => storeIfEnabled(t.key, bytes, t.wr, ctx, meta)

  private def writeThrough(req: RPCRequest): Stream[IO, ResponseFrame] =
    val missByID = req.body.values.toList.groupBy(_.id).collect { case (id, List(wr)) => id -> wr }
    inner(req).through(intercept(missByID, req.metadata))

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(
        req.body.values.toList.traverse { wr =>
          singleflight.lookup(keyFor(wr, req.metadata)).tupleLeft(wr)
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
      val wr        = missList.head
      val singleReq =
        if req.body.shape == Shape.Single && req.body.values.size == 1 then req
        else req.withBody(RequestBody.single(wr))
      handleSingleMiss(singleReq, wr, keyFor(wr, req.metadata))
    else handleBatchMisses(req, missList)

  private def joinedStream(
      wr: WireRequest,
      expectedId: RequestID,
      stream: Stream[IO, ResponseFrame]
  ): Stream[IO, ResponseFrame] =
    Stream.exec(instruments.recordCoalesceJoined(wr.method, nameAttribute)) ++
      stream.through(ResponseFrame.rewriteId(expectedId, wr.id))

  private def coalescedHitStream(wr: WireRequest, entry: ResponseCache.Entry): Stream[IO, ResponseFrame] =
    Stream.exec(instruments.recordCoalesceJoined(wr.method, nameAttribute)) ++
      Stream.chunk(ResponseFrame.withId(entry.bytes, entry.bounds, wr.id, entry.metadata))

  private def handleSingleMiss(
      singleReq: RPCRequest,
      wr: WireRequest,
      key: ResponseCache.Key
  ): Stream[IO, ResponseFrame] =
    Stream
      .resource(
        singleflight.runOne(key, wr.id) { writer =>
          FlightRouter.route(
            Map(wr.id -> FlightRouter.Target(wr, key, writer)),
            inner(singleReq),
            cache.maxBytes,
            shouldStore,
            storeTarget
          )
        }
      )
      .flatMap {
        case Result.Fill(stream)               => stream
        case Result.Joined(expectedId, stream) => joinedStream(wr, expectedId, stream)
        case Result.Hit(entry)                 => coalescedHitStream(wr, entry)
        case Result.Bypass                     => writeThrough(singleReq)
      }

  private def handleBatchMisses(req: RPCRequest, missList: NonEmptyList[WireRequest]): Stream[IO, ResponseFrame] =
    val items = missList.toList
    // Duplicate JSON-RPC IDs within the same batch make response-to-request correlation ambiguous;
    // bypass coalescing for the batch and let writeThrough filter out duplicate IDs from caching.
    if items.map(_.id).distinct.size != items.size then
      val batchReq = if missList.size == req.body.values.size then req else req.withBody(RequestBody.multiple(missList))
      writeThrough(batchReq)
    else
      Stream
        .resource(
          singleflight.run(items)(keyFor(_, req.metadata), _.id) { claimed =>
            val targets = claimed.map { (wr, writer) =>
              wr.id -> FlightRouter.Target(wr, keyFor(wr, req.metadata), writer)
            }.toMap
            val body = NonEmptyList.fromListUnsafe(claimed.map(_._1)) match
              case NonEmptyList(one, Nil) => RequestBody.single(one)
              case many                   => RequestBody.multiple(many)
            FlightRouter.route(targets, inner(req.withBody(body)), cache.maxBytes, shouldStore, storeTarget)
          }
        )
        .flatMap { resolved =>
          val itemStreams: List[Stream[IO, ResponseFrame]] = resolved.map {
            case (_, Result.Fill(stream))               => stream
            case (w, Result.Joined(expectedId, stream)) => joinedStream(w, expectedId, stream)
            case (w, Result.Hit(entry))                 => coalescedHitStream(w, entry)
            case (w, Result.Bypass)                     => writeThrough(req.withBody(RequestBody.single(w)))
          }

          itemStreams match
            case Nil      => Stream.empty
            case s :: Nil => s
            case many     =>
              Stream.eval(Semaphore[IO](1)).flatMap { sem =>
                Stream.emits(many.map(_.through(rpcObjectSyncPipe(sem)))).parJoinUnbounded
              }
        }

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
            end.id.flatMap(ctx => missByID.get(ctx.value).map(ctx -> _)).traverse_ { case (ctx, wr) =>
              storeIfEnabled(keyFor(wr, metadata), bytes, wr, ctx, end.metadata)
            }
          }
          .as(frame)
      }

  override def healthCheck: Check = inner.healthCheck

  override def dependencies: Map[String, Remote] = Map("cached" -> inner)

object Cached:

  private val nextNodeId = new AtomicInteger(0)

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
        if st.tooLarge || st.acc.size.toLong + h.chunk.size > maxBytes then
          (InterceptAcc(Chunk.empty, true), (frame, None))
        else (InterceptAcc(st.acc ++ h.chunk, false), (frame, None))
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
    val readCache: ResponseCache.Key => IO[Option[ResponseCache.Entry]] =
      if ttl > Duration.Zero then cache.get else _ => IO.pure(None)
    Singleflight
      .resource[ResponseCache.Key, RequestID, ResponseCache.Entry, ResponseFrame](
        readCache,
        ReplayTopic.create[ResponseFrame]
      )
      .map(sf => new Cached(inner, cache, ttl, name, instruments, sf))
