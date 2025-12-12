// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream
import scribe.cats.io.*

class Failover(primary: Remote, secondary: Remote) extends Remote:

  private def errorLog(size: Int): String =
    s"JRPC Failover: $size errors found, dispatching to secondary remote"

  override def apply(req: HttpRequest): IO[RouteResult] =
    primary(req).map {

      case RouteResult.Found(response) =>
        if response.status.isSuccess then
          val body = response.body
            .groupAdjacentBy(_.errored)
            .map {
              case (false, chunk) =>
                Stream.chunk(chunk)
              case (true, chunk) =>
                val retries = chunk.map(res => req.byID(res.id))
                Stream
                  .eval(info(errorLog(retries.size)))
                  .flatMap: _ =>
                    val failoverReq = req.copy(body = RequestBody.fromChunk(retries))
                    val failover    = Stream.eval(secondary(failoverReq))

                    failover.flatMap:
                      case RouteResult.Found(resp) => resp.body
                      case RouteResult.NotFound    => Stream.empty

            }
            .parJoinUnbounded

          RouteResult.Found(response.copy(body = body))
        else RouteResult.Found(response)
      case RouteResult.NotFound => RouteResult.NotFound
    }

  override def healthCheck: IO[Boolean] =
    (primary.healthCheck, secondary.healthCheck)
      .mapN((first, second) => first && second)

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣"   -> primary,
    "Secondary 2️⃣" -> secondary
  )
