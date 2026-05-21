// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import lobster.cache.ResponseCache
import lobster.cache.ResponseCache.Entry
import org.http4s.Status
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Counter
import org.typelevel.otel4s.metrics.Meter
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
 */
class Cached(
    inner: Remote,
    cache: ResponseCache,
    ttl: FiniteDuration,
    counter: Counter[IO, Long] = Counter.noop[IO, Long]
) extends Remote:

  private val nodeId: Int = System.identityHashCode(this)

  private def keyFor(wr: WireRequest): ResponseCache.Key =
    ResponseCache.Key(nodeId, wr.method.value, wr.params.map(_.noSpaces))

  private def idToken(id: RequestID): Array[Byte] = id match
    case RequestID.Num(v) => s""""id":$v""".getBytes("UTF-8")
    case RequestID.Txt(v) => s""""id":"$v"""".getBytes("UTF-8")

  private def synthesize(req: WireRequest, entry: Entry): List[ResponseFrame] =
    val (start, end) = entry.bounds
    val newId        = idToken(req.id)
    val c            = Chunk.array(entry.bytes)
    val patched      = c.take(start) ++ Chunk.array(newId) ++ c.drop(end)
    val ctx          = IDContext(req.id, start, start + newId.length)
    List(ResponseFrame.Header(Chunk.empty), ResponseFrame.BodyEnd(patched, Some(ctx)))

  override def apply(req: HttpRequest): IO[RouteResult] =
    val requests = req.body.values.toList
    requests.traverse(wr => cache.get(keyFor(wr)).tupleLeft(wr)).flatMap { lookups =>
      val (hits, misses) = lookups.partitionMap {
        case (wr, Some(entry)) => Left(wr -> entry)
        case (wr, None)        => Right(wr)
      }

      val countHits = hits.traverse_ { case (wr, _) =>
        counter.inc(Attribute("method", wr.method.value), Attribute("result", "hit"))
      }

      NonEmptyList.fromList(misses) match
        case None =>
          val stream = Stream.emits(hits.flatMap((wr, entry) => synthesize(wr, entry)))
          countHits >> IO.pure(RouteResult.Found(HttpResponse(Status.Ok, stream)))

        case Some(missList) =>
          val missBody =
            if missList.tail.isEmpty then RequestBody.single(missList.head)
            else RequestBody.multiple(missList)
          val missByID = missList.toList.map(wr => wr.id -> wr).toMap
          inner(req.copy(body = missBody)).flatMap {
            case RouteResult.NotFound   => IO.pure(RouteResult.NotFound)
            case RouteResult.Found(res) =>
              val intercepted = res.body.through(intercept(missByID))
              val hitStream   = Stream.emits(hits.flatMap((wr, entry) => synthesize(wr, entry)))
              countHits.as(RouteResult.Found(res.copy(body = hitStream ++ intercepted)))
          }
    }

  /**
   * Accumulate all frame bytes per response object; on BodyEnd, store the flat chunk in the cache
   * keyed by the corresponding miss request. The id-token byte range comes from the [[IDContext]]
   * carried by the BodyEnd frame, populated during the upstream parse.
   */
  private def intercept(missByID: Map[RequestID, WireRequest]): Pipe[IO, ResponseFrame, ResponseFrame] =
    def go(s: Stream[IO, ResponseFrame], acc: Chunk[Byte]): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons1.flatMap:
        case Some((frame, rest)) =>
          frame match
            case h: ResponseFrame.Header =>
              Pull.output1(h) >> go(rest, acc ++ h.chunk)
            case b: ResponseFrame.Body =>
              Pull.output1(b) >> go(rest, acc ++ b.chunk)
            case e: ResponseFrame.BodyEnd =>
              val allBytes = acc ++ e.chunk
              val cacheOp  = e.id.flatMap(ctx => missByID.get(ctx.value).map(ctx -> _)) match
                case Some((ctx, wr)) =>
                  cache.put(keyFor(wr), allBytes.toArray, wr.id, (ctx.from, ctx.to), ttl) >>
                    counter.inc(Attribute("method", wr.method.value), Attribute("result", "write"))
                case None => IO.unit
              Pull.eval(cacheOp) >> Pull.output1(e) >> go(rest, Chunk.empty)
            case err: ResponseFrame.Error =>
              Pull.output1(err) >> go(rest, Chunk.empty)
        case None => Pull.done

    s => go(s, Chunk.empty).stream

  override def healthCheck: Check = inner.healthCheck

  override def dependencies: Map[String, Remote] = Map("cached" -> inner)

object Cached:
  def of(inner: Remote, cache: ResponseCache, ttl: FiniteDuration, meter: Meter[IO]): Resource[IO, Cached] =
    Resource
      .eval(
        meter
          .counter[Long]("lobster_cache_requests")
          .withDescription("Cache hits and writes per RPC method")
          .withUnit("{request}")
          .create
      )
      .map(counter => new Cached(inner, cache, ttl, counter))
