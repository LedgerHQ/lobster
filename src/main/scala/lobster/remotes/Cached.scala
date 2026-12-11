// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Resource
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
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
 * When constructed via [[Cached.resource]] with `coalesce = true`, concurrent misses are
 * deduplicated via an internal [[Coalesce]] placed *around* the write-through interceptor: only the
 * single leader buffers the response and invokes `cache.put`, while followers stream directly from
 * the leader's fan-out without buffering or redundant cache writes.
 */
class Cached(
    inner: Remote,
    cache: ResponseCache,
    ttl: FiniteDuration,
    name: String,
    instruments: Instruments = Instruments.noop,
    coalesceMisses: Option[Remote => Remote] = None
) extends Remote:

  private val nodeId: Int = System.identityHashCode(this)

  private val nameAttribute = Attribute("remote.name", name)

  private def keyFor(wr: WireRequest, metadata: Map[String, String]): ResponseCache.Key =
    ResponseCache.Key(nodeId, wr.method.value, wr.params, metadata)

  private val writeThrough: Remote = new Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      // Exclude ambiguous duplicate JSON-RPC IDs from caching so one item's response cannot
      // be stored under another item's cache key.
      val missByID = req.body.values.toList.groupBy(_.id).collect { case (id, List(wr)) => id -> wr }
      inner(req).through(intercept(missByID, req.metadata))

    override def healthCheck: Check = inner.healthCheck

  private val missRemote: Remote =
    coalesceMisses.fold(writeThrough)(wrap => wrap(writeThrough))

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
            val missBody =
              if missList.tail.isEmpty then RequestBody.single(missList.head)
              else RequestBody.multiple(missList)
            hitStream ++ missRemote(req.withBody(missBody))

        recordOutcome ++ responses
      }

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

  def resource(
      inner: Remote,
      cache: ResponseCache,
      ttl: FiniteDuration,
      name: String,
      instruments: Instruments = Instruments.noop,
      coalesce: Boolean = false,
      coalesceInstruments: CoalesceInstruments = CoalesceInstruments.noop,
      batchObjectMaxBytes: Int = Coalesce.DefaultBatchObjectMaxBytes,
      followerBufferChunks: Int = Coalesce.DefaultFollowerBufferChunks
  ): Resource[IO, Cached] =
    if !coalesce then Resource.pure(new Cached(inner, cache, ttl, name, instruments))
    else
      for
        supervisor <- Supervisor[IO](await = false)
        inFlight   <- Resource.eval(IO.delay(new ConcurrentHashMap[Coalesce.Key, Coalesce.Flight]()))
      yield new Cached(
        inner,
        cache,
        ttl,
        name,
        instruments,
        coalesceMisses = Some(wt =>
          new Coalesce(
            wt,
            inFlight,
            name,
            coalesceInstruments,
            batchObjectMaxBytes,
            followerBufferChunks,
            Some(supervisor)
          )
        )
      )
