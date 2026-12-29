// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import _root_.scribe.cats.io.*
import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Chunk
import lobster.cache.ResponseCache
import lobster.cache.ResponseCache.Key
import lobster.core.Singleflight
import lobster.response.ResponseFlights
import lobster.response.ResponseFlights.Result
import org.typelevel.otel4s.Attribute
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration

/**
 * Wraps an inner [[Remote]], serving recent successful responses from Caffeine and coalescing
 * concurrent identical HTTP misses via [[Singleflight]]:
 *   - Cache hits are served directly from the cache with caller `id` spliced (zero JSON re-parsing).
 *   - On concurrent HTTP misses, [[ResponseFlights]] shares one upstream response and rewrites
 *     the ID for each subscriber.
 *   - Setting `ttl <= 0` skips the storage and acts as pure in-flight request deduplication.
 */
class Cached private (
    inner: Remote,
    private[lobster] val cache: ResponseCache,
    ttl: FiniteDuration,
    name: String,
    instruments: Instruments,
    singleflight: ResponseFlights[Key]
) extends Remote:

  import Cached.*

  private val nameAttribute        = Attribute("remote.name", name)
  private val shouldStore: Boolean = ttl > Duration.Zero

  private def readCache(keys: List[Key]): IO[Map[Key, ResponseCache.Entry]] =
    if shouldStore then
      cache
        .getAll(keys)
        .handleErrorWith(err =>
          warn(s"[cache $name] read failed, going upstream: ${err.getClass.getSimpleName}: ${err.getMessage}")
            .as(Map.empty)
        )
    else IO.pure(Map.empty)

  private def keyFor(wr: WireRequest, metadata: Map[String, String]): Key =
    Key(name, wr.method.value, wr.params, metadata)

  private def storeIfEnabled(
      key: Key,
      bytes: Array[Byte],
      ctx: IDContext.Found,
      metadata: Option[Chunk[Byte]]
  ): IO[Unit] =
    if shouldStore && ctx.isValidFor(bytes.length) then
      cache.put(key, bytes, ctx.value, (ctx.from, ctx.to), ttl, metadata)
    else IO.unit

  private def writeThrough(req: RPCRequest): ResponseStream =
    if !shouldStore then inner(req)
    else
      val missByID = req.body.values.toList.groupBy(_.id).collect { case (id, List(wr)) => id -> wr }
      inner(req).tapSuccessful(cache.maxBytes) { hit =>
        missByID.get(hit.id.value).traverse_ { wr =>
          storeIfEnabled(keyFor(wr, req.metadata), hit.bytes, hit.id, hit.metadata).attempt.void
        }
      }

  override def apply(req: RPCRequest): ResponseStream =
    val lookups = req.body.values.toList.map(wr => wr -> keyFor(wr, req.metadata))
    ResponseStream.eval(readCache(lookups.map(_._2))) { entries =>
      val (hits, misses) = lookups.partitionMap((wr, key) => entries.get(key).map(wr -> _).toLeft(wr))

      val recordHits = ResponseStream.exec(
        instruments.recordCacheOutcome(hits.map((wr, _) => wr), CacheOutcome.Hit, nameAttribute)
      )

      val hitStream = ResponseStream.concat(hits.map { (wr, entry) =>
        ResponseStream.stored(wr.id, entry.bytes, entry.bounds, entry.metadata)
      })

      val responses = NonEmptyList.fromList(misses) match
        case None           => hitStream
        case Some(missList) =>
          if req.transport == Transport.Http then hitStream ++ handleHttpMisses(req, missList)
          else
            val missBody =
              if missList.tail.isEmpty then RequestBody.single(missList.head)
              else RequestBody.multiple(missList)
            hitStream ++
              ResponseStream.exec(instruments.recordCacheOutcome(misses, CacheOutcome.Miss, nameAttribute)) ++
              writeThrough(req.withBody(missBody))

      recordHits ++ responses
    }

  private def handleHttpMisses(req: RPCRequest, missList: NonEmptyList[WireRequest]): ResponseStream =
    val items = missList.toList
    // Duplicate JSON-RPC IDs within the same batch make response-to-request correlation ambiguous;
    // bypass coalescing for the batch and let writeThrough filter out duplicate IDs from caching.
    if !hasUniqueIds(items) then
      val batchReq = if missList.size == req.body.values.size then req else req.withBody(RequestBody.multiple(missList))
      ResponseStream.exec(instruments.recordCacheOutcome(items, CacheOutcome.Miss, nameAttribute)) ++ writeThrough(
        batchReq
      )
    else
      def reqFor(wrs: NonEmptyList[WireRequest]): RPCRequest =
        if wrs.tail.isEmpty then
          if req.body.shape == Shape.Single then req else req.withBody(RequestBody.single(wrs.head))
        else req.withBody(RequestBody.multiple(wrs))

      val byId    = items.map(wr => wr.id -> wr).toMap
      val keyById = items.map(wr => wr.id -> keyFor(wr, req.metadata)).toMap
      def save(id: RequestID, bytes: Array[Byte], ctx: IDContext.Found, meta: Option[Chunk[Byte]]) =
        storeIfEnabled(keyById(id), bytes, ctx, meta)

      ResponseStream.resource(
        singleflight.run(items.map(wr => Singleflight.Request(keyById(wr.id), wr.id))) { jobs =>
          readCache(jobs.toList.map(job => keyById(job.id)))
            .flatMap(entries =>
              jobs.traverse { job =>
                entries.get(keyById(job.id)) match
                  case Some(entry) if IDContext.validBounds(entry.bounds._1, entry.bounds._2, entry.bytes.length) =>
                    (instruments.recordCacheOutcome(byId(job.id).method, CacheOutcome.Hit, nameAttribute) *>
                      job.complete(entry.bytes, entry.bounds, entry.metadata)).as(None)
                  case _ =>
                    instruments
                      .recordCacheOutcome(byId(job.id).method, CacheOutcome.Miss, nameAttribute)
                      .as(Some(job))
              }
            )
            .flatMap { maybeTargets =>
              NonEmptyList.fromList(maybeTargets.toList.flatten) match
                case None          => IO.unit
                case Some(targets) =>
                  IO.defer(
                    ResponseFlights
                      .route(
                        targets,
                        inner(reqFor(targets.map(t => byId(t.id)))),
                        cache.maxBytes,
                        shouldStore,
                        save
                      )
                  )
            }
        }
      ) { results =>
        ResponseStream.merge(items.zip(results).map {
          case (_, Result.Fill(stream))   => stream
          case (w, Result.Joined(stream)) =>
            ResponseStream
              .exec(instruments.recordCacheOutcome(w.method, CacheOutcome.Coalesced, nameAttribute)) ++ stream
          case (w, Result.Bypass) =>
            val key = keyById(w.id)
            ResponseStream.eval(readCache(List(key))) { entries =>
              entries.get(key) match
                case Some(entry) =>
                  ResponseStream
                    .exec(instruments.recordCacheOutcome(w.method, CacheOutcome.Coalesced, nameAttribute)) ++
                    ResponseStream.stored(w.id, entry.bytes, entry.bounds, entry.metadata)
                case None =>
                  ResponseStream.exec(instruments.recordCacheOutcome(w.method, CacheOutcome.Miss, nameAttribute)) ++
                    writeThrough(reqFor(NonEmptyList.one(w)))
            }
        })
      }

  override def healthCheck: Check = inner.healthCheck

  override def dependencies: Map[String, Remote] = Map("cached" -> inner)

object Cached:

  private def hasUniqueIds(calls: List[WireRequest]): Boolean =
    calls.sizeIs == 1 || calls.map(_.id).distinct.sizeCompare(calls) == 0

  def resource(
      inner: Remote,
      cache: ResponseCache,
      ttl: FiniteDuration,
      name: String,
      instruments: Instruments = Instruments.noop
  ): Resource[IO, Cached] =
    ResponseFlights
      .resource[Key]
      .map(sf => new Cached(inner, cache, ttl, name, instruments, sf))
