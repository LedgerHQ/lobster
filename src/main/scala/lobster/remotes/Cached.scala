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
import io.circe.Json
import io.circe.JsonObject
import java.nio.charset.StandardCharsets.UTF_8
import lobster.RPCRequest.Key
import lobster.core.Singleflight
import lobster.core.Singleflight.Result
import lobster.desc.RemoteDesc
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
    private[lobster] val store: Remote,
    ttl: FiniteDuration,
    name: String,
    instruments: Instruments,
    bufferLimit: ResponseBufferLimit,
    router: FlightRouter[Key]
) extends Remote:

  import Cached.*

  private val nameAttribute        = Attribute("remote.name", name)
  private val shouldStore: Boolean = ttl > Duration.Zero

  private def readCache(
      calls: NonEmptyList[WireRequest],
      metadata: Map[String, String]
  ): IO[Map[RequestID, Collected]] =
    if !shouldStore then IO.pure(Map.empty)
    else
      IO.defer {
        val body    = if calls.tail.isEmpty then RequestBody.single(calls.head) else RequestBody.multiple(calls)
        val request = RPCRequest(WireBody.Built(body), metadata)
        store.healthCheck.get.ifM(
          store(request).collectSuccessful(bufferLimit.bytes).map(hit => hit.id.value -> hit).compile.to(Map),
          IO.pure(Map.empty)
        )
      }.handleErrorWith(err =>
        warn(s"[cache $name] read failed, going upstream: ${err.getClass.getSimpleName}").as(Map.empty)
      )

  private def storeIfEnabled(
      key: Key,
      bytes: Array[Byte],
      ctx: IDContext.Found,
      metadata: Option[Chunk[Byte]]
  ): IO[Unit] =
    if !shouldStore || !ctx.isValidFor(bytes.length) then IO.unit
    else
      store.healthCheck.get.flatMap { healthy =>
        if !healthy then IO.unit
        else
          val result = io.circe.jawn.parseByteArray(bytes).toOption.flatMap(_.asObject).flatMap(_("result"))
          result.filterNot(_.isNull).traverse_ { value =>
            val fields = JsonObject(
              "method" -> Json.fromString(key.method),
              "ttlMs"  -> Json.fromLong(ttl.toMillis),
              "result" -> value
            )
            val keyed = key.params.fold(fields)(params => fields.add("params", params))
            val extra = metadata.flatMap { chunk =>
              val suffix = new String(chunk.toArray, UTF_8).stripPrefix(",")
              io.circe.parser.parse(s"{$suffix}").toOption.flatMap(_.asObject).flatMap(_("__metadata"))
            }
            val params = extra.fold(keyed)(meta => keyed.add("metadata", meta))
            val call   = WireRequest(ctx.value, RpcMethod("store.put"), Some(Json.fromJsonObject(params)))
            store(RPCRequest(WireBody.Built(RequestBody.single(call)), key.metadata)).drain
          }
      }

  private def writeThrough(req: RPCRequest): ResponseStream =
    if !shouldStore then inner(req)
    else
      inner(req).tapSuccessful(bufferLimit.bytes) { hit =>
        req.body.parsed.uniqueByID.get(hit.id.value).traverse_ { wr =>
          storeIfEnabled(Key.from(wr, req.metadata), hit.bytes, hit.id, hit.metadata).attempt.void
        }
      }

  // Identical HTTP requests share the store lookup as well as the upstream call.
  override def apply(req: RPCRequest): ResponseStream =
    if req.transport == Transport.Http && hasUniqueIds(req.body.toList) then
      handleHttpMisses(req, req.body.values, lookup = true)
    else readThenForward(req)

  private def readThenForward(req: RPCRequest): ResponseStream =
    // Duplicate caller IDs cannot correlate out-of-order replies. Use distinct IDs just for this lookup.
    val lookups = req.body.values.zipWithIndex.map((wr, i) => wr -> wr.copy(id = RequestID.Num(i)))
    readCache(lookups.map(_._2), req.metadata).respond { entries =>
      val (hits, misses) = lookups.toList.partitionMap { (wr, lookup) =>
        entries
          .get(lookup.id)
          .map(hit => wr -> hit.replay(wr.id, bufferLimit))
          .toLeft(wr)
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
      def save(id: RequestID, bytes: Array[Byte], ctx: IDContext.Found, meta: Option[Chunk[Byte]]) =
        storeIfEnabled(keyById(id), bytes, ctx, meta)

      // Only one subscription per key can make progress while this batch writes an object.
      val leaders    = items.distinctBy(wr => keyById(wr.id))
      val duplicates =
        if leaders.size == items.size then Map.empty[Key, List[WireRequest]]
        else items.groupBy(wr => keyById(wr.id)).view.mapValues(_.tail).toMap
      val flights = router.run(leaders.map(wr => Singleflight.Request(keyById(wr.id), wr.id))) { jobs =>
        val read = if lookup then readCache(jobs.map(job => byId(job.id)), req.metadata)
        else IO.pure(Map.empty[RequestID, Collected])
        val misses = read.flatMap { entries =>
          jobs.toList.traverseFilter { job =>
            entries.get(job.id) match
              case Some(hit) =>
                (instruments.recordCacheOutcome(byId(job.id).method, CacheOutcome.Hit, nameAttribute) *>
                  job.complete(hit)).as(None)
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
              save,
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

  override def dependencies: Map[String, Remote] = Map("cached" -> inner, "store" -> store)

object Cached:

  private def hasUniqueIds(calls: List[WireRequest]): Boolean =
    calls.sizeIs == 1 || calls.map(_.id).distinct.sizeCompare(calls) == 0

  def resource(
      inner: Remote,
      store: Remote,
      ttl: FiniteDuration,
      name: String,
      instruments: Instruments = Instruments.noop,
      bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default
  ): Resource[IO, Cached] =
    for
      _      <- Resource.eval(IO.fromEither(RemoteDesc.Cache.validateTtl(ttl).leftMap(new IllegalArgumentException(_))))
      router <- FlightRouter.resource[Key](bufferLimit)
    yield new Cached(inner, store, ttl, name, instruments, bufferLimit, router)
