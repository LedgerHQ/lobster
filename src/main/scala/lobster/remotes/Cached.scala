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
import lobster.cache.ResponseCache
import lobster.cache.ResponseCache.Entry
import org.http4s.Status
import scala.annotation.tailrec
import scala.concurrent.duration.FiniteDuration

/**
 * Wraps an inner [[Remote]], serving recent successful responses from a process-wide cache.
 *
 * Cache key is `ResponseCache.Key(nodeId, method, paramsJson)` so each [[Cached]] instance namespaces
 * its own entries. The request `id` is excluded from the key (it is response-correlation only) and
 * is rewritten on cache hits so cached entries serve any caller's id.
 *
 * Errored responses (`ResponseFrame.Error`) are not cached; only frames reaching `BodyEnd` are.
 * Id rewriting is done by byte-level token search-and-splice on the flat stored bytes — no JSON parsing.
 */
class Cached(inner: Remote, cache: ResponseCache, ttl: FiniteDuration) extends Remote:

  private val nodeId: Int = System.identityHashCode(this)

  private def keyFor(wr: WireRequest): ResponseCache.Key =
    ResponseCache.Key(nodeId, wr.method.value, wr.params.map(_.noSpaces))

  private def idToken(id: RequestID): Array[Byte] = id match
    case RequestID.Num(v) => s""""id":$v""".getBytes("UTF-8")
    case RequestID.Txt(v) => s""""id":"$v"""".getBytes("UTF-8")

  // Finds needle only at depth 1 (directly inside the root JSON object),
  // skipping over nested {}/[] pairs and string contents so a matching
  // token buried inside a result value is never mistaken for the real field.
  private def indexOfBytes(haystack: Array[Byte], needle: Array[Byte]): Int =
    def needleAt(i: Int): Boolean =
      i + needle.length <= haystack.length &&
        java.util.Arrays.equals(haystack, i, i + needle.length, needle, 0, needle.length)

    @tailrec
    def go(i: Int, depth: Int, inString: Boolean, escaped: Boolean): Int =
      if i >= haystack.length then -1
      else
        val b = haystack(i)
        if escaped then go(i + 1, depth, inString, false)
        else if inString then
          if b == '\\' then go(i + 1, depth, true, true)
          else if b == '"' then go(i + 1, depth, false, false)
          else go(i + 1, depth, true, false)
        else if depth == 1 && needleAt(i) then i
        else b.toChar match
          case '{' | '[' => go(i + 1, depth + 1, false, false)
          case '}' | ']' => go(i + 1, depth - 1, false, false)
          case '"'       => go(i + 1, depth, true, false)
          case _         => go(i + 1, depth, false, false)

    go(0, 0, false, false)

  private def synthesize(req: WireRequest, entry: Entry): List[ResponseFrame] =
    val (start, end) = entry.bounds
    val c            = Chunk.array(entry.bytes)
    val patched      = c.take(start) ++ Chunk.array(idToken(req.id)) ++ c.drop(end)
    List(ResponseFrame.Header(Chunk.empty), ResponseFrame.BodyEnd(patched, Some(req.id)))

  override def apply(req: HttpRequest): IO[RouteResult] =
    val requests = req.body.values.toList
    requests.traverse(wr => cache.get(keyFor(wr)).tupleLeft(wr)).flatMap { lookups =>
      val (hits, misses) = lookups.partitionMap {
        case (wr, Some(entry)) => Left(wr -> entry)
        case (wr, None)        => Right(wr)
      }

      NonEmptyList.fromList(misses) match
        case None =>
          val stream = Stream.emits(hits.flatMap((wr, entry) => synthesize(wr, entry)))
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
              val hitStream   = Stream.emits(hits.flatMap((wr, entry) => synthesize(wr, entry)))
              RouteResult.Found(res.copy(body = hitStream ++ intercepted))
          }
    }

  /**
   * Accumulate all frame bytes per response object; on BodyEnd, store the flat chunk in the cache.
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
              val cacheOp  = e.id.flatMap(missByID.get) match
                case Some(wr) => maybeCache(wr, allBytes)
                case None     => IO.unit
              Pull.eval(cacheOp) >> Pull.output1(e) >> go(rest, Chunk.empty)
            case err: ResponseFrame.Error =>
              Pull.output1(err) >> go(rest, Chunk.empty)
        case None => Pull.done

    s => go(s, Chunk.empty).stream

  private def maybeCache(wr: WireRequest, allBytes: Chunk[Byte]): IO[Unit] =
    val bytes  = allBytes.toArray
    val needle = idToken(wr.id)
    val idx    = indexOfBytes(bytes, needle)
    if idx >= 0 then cache.put(keyFor(wr), bytes, wr.id, (idx, idx + needle.length), ttl)
    else IO.unit

  override def healthCheck: IO[Boolean] = inner.healthCheck

  override def dependencies: Map[String, Remote] = Map("cached" -> inner)
