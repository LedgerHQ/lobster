// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import fs2.Chunk
import fs2.Pull
import fs2.Stream
import lobster.Check.*
import scribe.cats.io.*

class Failover(primary: Remote, secondary: Remote) extends Remote:

  private def errorLog(size: Int): String =
    s"JRPC Failover: $size errors found, dispatching to secondary remote"

  override def apply(req: HttpRequest): IO[RouteResult] =
    primary(req).map {
      case RouteResult.Found(response, rl) =>
        if response.status.isSuccess then
          RouteResult.Found(response.copy(body = failoverErrors(response.body, req)), rl)
        else RouteResult.Found(response, rl)
      case RouteResult.NotFound     => RouteResult.NotFound
      case RouteResult.Exhausted(d) => RouteResult.Exhausted(d)
    }

  /**
   * Walks the primary frame stream, forwarding success frames immediately and
   * batching consecutive error for dispatch to the secondary.
   */
  private def failoverErrors(
      body: Stream[IO, ResponseFrame],
      req: HttpRequest
  ): Stream[IO, ResponseFrame] =

    def dispatchErrors(errors: List[ResponseFrame.Error]): Pull[IO, ResponseFrame, Unit] =
      val retries = Chunk.from(errors.flatMap(e => req.byID.get(e.id)))
      if retries.isEmpty then Pull.done
      else
        val failoverReq = req.copy(body = RequestBody.fromChunk(retries))
        Pull.eval(info(errorLog(retries.size))) >>
          Stream
            .eval(secondary(failoverReq))
            .flatMap:
              case RouteResult.Found(resp, _) => resp.body
              case RouteResult.NotFound       => Stream.empty
              case RouteResult.Exhausted(_)   => Stream.empty
            .pull
            .echo

    def go(s: Stream[IO, ResponseFrame], errors: List[ResponseFrame.Error]): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons1.flatMap:
        case Some((e: ResponseFrame.Error, rest)) =>
          go(rest, e :: errors)
        case Some((frame, rest)) =>
          val flush = if errors.nonEmpty then dispatchErrors(errors.reverse) else Pull.done
          flush >> Pull.output1(frame) >> go(rest, Nil)
        case None =>
          if errors.nonEmpty then dispatchErrors(errors.reverse)
          else Pull.done

    go(body, Nil).stream

  override val healthCheck: Check =
    primary.healthCheck && secondary.healthCheck

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣"   -> primary,
    "Secondary 2️⃣" -> secondary
  )
