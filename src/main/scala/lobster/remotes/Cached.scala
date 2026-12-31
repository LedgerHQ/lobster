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
import lobster.core.Singleflight
import lobster.core.Singleflight.Result
import lobster.desc.RemoteDesc
import lobster.remotes.Store.Entry
import lobster.remotes.Store.Key
import lobster.response.FlightRouter
import lobster.response.ResponseStream.Collected
import org.typelevel.otel4s.Attribute
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration

/**
 * Wraps an inner [[Remote]], serving recent successful responses from a store and coalescing
 * concurrent identical HTTP misses via [[Singleflight]]:
 *   - Cache hits are served directly from the cache with caller `id` spliced (zero JSON re-parsing).
 *   - On concurrent HTTP misses, [[FlightRouter]] shares one upstream response and rewrites
 *     the ID for each subscriber.
 *   - Setting `ttl = 0` skips storage and only deduplicates in-flight requests.
 */
class Cached private (
    inner: Remote,
    private[lobster] val store: StoreStrategy,
    ttl: FiniteDuration,
    name: String,
    instruments: Instruments,
    bufferLimit: ResponseBufferLimit,
    router: FlightRouter[Key]
) extends Remote:

  import Cached.*

  private val nameAttribute        = Attribute("remote.name", name)
  private val shouldStore: Boolean = ttl > Duration.Zero

  private def readable(entry: Entry): Boolean = entry.valid && entry.bytes.length <= bufferLimit.bytes

  private def readCache(keys: => List[Key]): IO[Map[Key, Entry]] =
    if !shouldStore then IO.pure(Map.empty)
    else
      store.healthCheck.get
        .ifM(IO.defer(store.getAll(keys)), IO.pure(Map.empty[Key, Entry]))
        .handleErrorWith(err =>
          warn(s"[cache $name] read failed, going upstream: ${err.getClass.getSimpleName}").as(Map.empty)
        )

  private def save(key: Key, response: Collected): IO[Unit] =
    IO.defer {
      val expiry = ttl.fromNow
      store.healthCheck.get.flatMap { healthy =>
        if !healthy then IO.unit
        else
          store.put(
            key,
            StoredResponse(Entry(response.bytes, (response.id.from, response.id.to), response.upstream), expiry)
          )
      }
    }

  private def writeThrough(req: RPCRequest): ResponseStream =
    if !shouldStore then inner(req)
    else
      inner(req).tapSuccessful(bufferLimit.bytes) { hit =>
        req.body.parsed.uniqueByID.get(hit.id.value).traverse_ { wr =>
          save(Key.from(wr, req.metadata), hit).attempt.void
        }
      }

  // Identical HTTP requests share the store lookup as well as the upstream call.
  override def apply(req: RPCRequest): ResponseStream =
    if req.transport == Transport.Http && hasUniqueIds(req.body.toList) then
      handleHttpMisses(req, req.body.values, lookup = true)
    else readThenForward(req)

  private def readThenForward(req: RPCRequest): ResponseStream =
    val lookups = req.body.toList.map(wr => wr -> Key.from(wr, req.metadata))
    readCache(lookups.map(_._2).distinct).respond { entries =>
      val (hits, misses) = lookups.partitionMap { (wr, key) =>
        entries.get(key).filter(readable).map(hit => wr -> hit.replay(wr.id)).toLeft(wr)
      }

      val cached = instruments.recordCacheOutcome(hits.map(_._1), CacheOutcome.Hit, nameAttribute).thenRespond {
        ResponseStream.concat(hits.map(_._2))
      }
      cached ++ NonEmptyList.fromList(misses).fold(ResponseStream.empty) { batch =>
        if req.transport == Transport.Http then handleHttpMisses(req, batch, lookup = false)
        else
          val body = if batch.tail.isEmpty then RequestBody.single(batch.head) else RequestBody.multiple(batch)
          instruments
            .recordCacheOutcome(misses, CacheOutcome.Miss, nameAttribute)
            .thenRespond(writeThrough(req.withBody(body)))
      }
    }

  private def handleHttpMisses(
      req: RPCRequest,
      missList: NonEmptyList[WireRequest],
      lookup: Boolean
  ): ResponseStream =
    val items = missList.toList
    // Duplicate JSON-RPC IDs within the same batch make response-to-request correlation ambiguous;
    // bypass coalescing for the batch and let writeThrough filter out duplicate IDs from caching.
    if !lookup && !hasUniqueIds(items) then
      val batchReq = if missList.size == req.body.values.size then req else req.withBody(RequestBody.multiple(missList))
      instruments.recordCacheOutcome(items, CacheOutcome.Miss, nameAttribute).thenRespond(writeThrough(batchReq))
    else
      def reqFor(wrs: NonEmptyList[WireRequest]): RPCRequest =
        if wrs.tail.isEmpty then
          if req.body.shape == Shape.Single then req else req.withBody(RequestBody.single(wrs.head))
        else req.withBody(RequestBody.multiple(wrs))

      val byId    = items.map(wr => wr.id -> wr).toMap
      val keyById = items.map(wr => wr.id -> Key.from(wr, req.metadata)).toMap

      // Only one subscription per key can make progress while this batch writes an object.
      val leaders    = items.distinctBy(wr => keyById(wr.id))
      val duplicates =
        if leaders.size == items.size then Map.empty[Key, List[WireRequest]]
        else items.groupBy(wr => keyById(wr.id)).view.mapValues(_.tail).toMap
      val flights = router.run(leaders.map(wr => Singleflight.Request(keyById(wr.id), wr.id))) { jobs =>
        val read = if lookup then readCache(jobs.toList.map(job => keyById(job.id)))
        else IO.pure(Map.empty[Key, Entry])
        val misses = read.flatMap { entries =>
          jobs.toList.traverseFilter { job =>
            entries.get(keyById(job.id)).filter(readable) match
              case Some(hit) =>
                (instruments.recordCacheOutcome(byId(job.id).method, CacheOutcome.Hit, nameAttribute) *>
                  job.complete(hit.bytes, hit.bounds, hit.upstream)).as(None)
              case None =>
                instruments.recordCacheOutcome(byId(job.id).method, CacheOutcome.Miss, nameAttribute).as(Some(job))
          }
        }
        // During lookup every key matters. Once hits complete, only the misses keep the upstream alive.
        FlightRouter.whileSubscribed(jobs)(misses).flatMap { remaining =>
          remaining.flatMap(NonEmptyList.fromList).traverse_ { targets =>
            FlightRouter.route(
              targets,
              inner(reqFor(targets.map(t => byId(t.id)))),
              bufferLimit.bytes,
              shouldStore,
              hit => save(keyById(hit.id.value), hit),
              maxBufferBytes = bufferLimit.bytes
            )
          }
        }
      }
      flights.respond { results =>
        def response(w: WireRequest, result: Result[RequestID, ResponseStream]): ResponseStream = result match
          case Result.Fill(stream)      => stream
          case Result.Joined(_, stream) =>
            instruments.recordCacheOutcome(w.method, CacheOutcome.Coalesced, nameAttribute).thenRespond(stream)
          case Result.Bypass =>
            instruments.recordCacheOutcome(w.method, CacheOutcome.Miss, nameAttribute).thenRespond {
              writeThrough(reqFor(NonEmptyList.one(w)))
            }
        ResponseStream.merge(leaders.zip(results).map { (leader, result) =>
          val stream = response(leader, result)
          duplicates.getOrElse(keyById(leader.id), Nil) match
            case Nil  => stream
            case rest =>
              val ids = rest.map(_.id)
              instruments.recordCacheOutcome(rest, CacheOutcome.Coalesced, nameAttribute).thenRespond {
                stream.replayForDuplicates(leader.id, ids, bufferLimit) {
                  val error =
                    JrpcErrors.internalError(s"batch replay exceeded maxResponseBufferBytes=${bufferLimit.bytes}")
                  ResponseStream.errors(ids, error)
                }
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
      store: StoreStrategy,
      ttl: FiniteDuration,
      name: String,
      instruments: Instruments = Instruments.noop,
      bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default
  ): Resource[IO, Cached] =
    for
      _      <- Resource.eval(IO.fromEither(RemoteDesc.Cache.validateTtl(ttl).leftMap(new IllegalArgumentException(_))))
      router <- FlightRouter.resource[Key](bufferLimit)
    yield new Cached(inner, store, ttl, name, instruments, bufferLimit, router)
