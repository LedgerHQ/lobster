// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import io.circe.Json
import io.circe.parser
import lobster.cache.ResponseCache
import org.http4s.Status
import scala.concurrent.duration.FiniteDuration

/**
 * Wraps an inner [[Remote]], serving recent successful responses from a process-wide cache.
 *
 * Cache key is `nodeHash << 32 | hashCode(method, params)` so each [[Cached]] instance namespaces
 * its own entries. The request `id` is excluded from the key (it is response-correlation only) and
 * is rewritten on cache hits so cached entries serve any caller's id.
 *
 * Errored responses (`error` field set, or no `result`) are not cached.
 */
class Cached(inner: Remote, cache: ResponseCache, ttl: FiniteDuration) extends Remote:

  private val nodeHash: Int = System.identityHashCode(this)

  private def keyFor(wr: WireRequest): Long =
    val low = (wr.method, wr.params).hashCode().toLong & 0xffffffffL
    (nodeHash.toLong << 32) | low

  private def idJson(id: RequestID): Json = id match
    case RequestID.Num(v) => Json.fromInt(v)
    case RequestID.Txt(v) => Json.fromString(v)

  private def synthesize(id: RequestID, cached: Json): ResponseFrame =
    val withId = cached.mapObject(_.add("id", idJson(id)))
    val bytes  = Chunk.array(withId.noSpaces.getBytes("UTF-8"))
    ResponseFrame.BodyEnd(bytes, Some(id))

  override def apply(req: HttpRequest): IO[RouteResult] =
    val requests = req.body.values.toList
    requests.traverse(wr => cache.get(keyFor(wr)).tupleLeft(wr)).flatMap { lookups =>
      val (hits, misses) = lookups.partitionMap {
        case (wr, Some(json)) => Left(wr -> json)
        case (wr, None)       => Right(wr)
      }

      NonEmptyList.fromList(misses) match
        case None =>
          val stream = Stream.emits(hits.map((wr, json) => synthesize(wr.id, json)))
          IO.pure(RouteResult.Found(HttpResponse(Status.Ok, stream)))

        case Some(missList) =>
          val missBody =
            if missList.tail.isEmpty then RequestBody.single(missList.head)
            else RequestBody.multiple(missList)
          val missByID = missList.toList.map(wr => wr.id -> wr).toMap
          inner(req.copy(body = missBody)).map {
            case RouteResult.NotFound   => RouteResult.NotFound
            case RouteResult.Found(res) =>
              val intercepted = res.body.through(intercept(missByID))
              val hitStream   = Stream.emits(hits.map((wr, json) => synthesize(wr.id, json)))
              RouteResult.Found(res.copy(body = hitStream ++ intercepted))
          }
    }

  /**
   * Buffer Header/Body bytes per object; on BodyEnd, parse and cache successful responses.
   */
  private def intercept(missByID: Map[RequestID, WireRequest]): Pipe[IO, ResponseFrame, ResponseFrame] =
    def go(s: Stream[IO, ResponseFrame], buffered: Chunk[Byte]): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons1.flatMap:
        case Some((frame, rest)) =>
          frame match
            case h: ResponseFrame.Header =>
              Pull.output1(h) >> go(rest, buffered ++ h.chunk)
            case b: ResponseFrame.Body =>
              Pull.output1(b) >> go(rest, buffered ++ b.chunk)
            case e: ResponseFrame.BodyEnd =>
              val full    = buffered ++ e.chunk
              val cacheOp = e.id.flatMap(missByID.get) match
                case Some(wr) => maybeCache(wr, full)
                case None     => IO.unit
              Pull.eval(cacheOp) >> Pull.output1(e) >> go(rest, Chunk.empty)
            case err: ResponseFrame.Error =>
              Pull.output1(err) >> go(rest, Chunk.empty)
        case None => Pull.done

    s => go(s, Chunk.empty).stream

  private def maybeCache(wr: WireRequest, raw: Chunk[Byte]): IO[Unit] =
    parser.parse(new String(raw.toArray, "UTF-8")) match
      case Left(_)     => IO.unit
      case Right(json) =>
        val obj           = json.asObject
        val hasError      = obj.flatMap(_("error")).exists(j => !j.isNull)
        val resultPresent = obj.flatMap(_("result")).exists(j => !j.isNull)
        if hasError || !resultPresent then IO.unit
        else cache.put(keyFor(wr), json, ttl)

  override def healthCheck: IO[Boolean] = inner.healthCheck

  override def dependencies: Map[String, Remote] = Map("cached" -> inner)
