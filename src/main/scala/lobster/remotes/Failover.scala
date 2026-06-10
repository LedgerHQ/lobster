// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pull
import fs2.Stream
import lobster.Check.*
import scribe.cats.io.*

object Failover:
  def apply(primary: Remote, secondary: Remote, mode: FailoverHealthMode = FailoverHealthMode.All): Failover =
    val hc = mode match
      case FailoverHealthMode.All        => primary.healthCheck && secondary.healthCheck
      case FailoverHealthMode.AtLeastOne => primary.healthCheck || secondary.healthCheck
    new Failover(primary, secondary, hc)

class Failover(primary: Remote, secondary: Remote, override val healthCheck: Check) extends Remote:

  private def errorLog(size: Int): String =
    s"JRPC Failover: $size errors found, dispatching to secondary remote"

  override def apply(req: HttpRequest): IO[RouteResult] =
    primary.healthCheck.get.flatMap:
      case false =>
        secondary.healthCheck.get.flatMap:
          case true  => secondary(req)
          case false => RouteResult.NotFound.pure
      case true =>
        primary(req).flatMap:
          case RouteResult.Found(response) if response.status.isSuccess =>
            secondary.healthCheck.get.map:
              case true  => RouteResult.Found(response.copy(body = failoverErrors(response.body, req, secondary)))
              case false => RouteResult.Found(response)
          case result => IO.pure(result)

  /**
   * Walks the first remote's frame stream, forwarding success frames immediately and
   * batching consecutive errors for dispatch to the second remote.
   */
  private def failoverErrors(
      body: Stream[IO, ResponseFrame],
      req: HttpRequest,
      fallback: Remote
  ): Stream[IO, ResponseFrame] =

    def dispatchErrors(errors: List[ResponseFrame.Error]): Pull[IO, ResponseFrame, Unit] =
      val retries = Chunk.from(errors.flatMap(e => req.byID.get(e.id)))
      if retries.isEmpty then Pull.done
      else
        val failoverReq = req.copy(body = RequestBody.fromChunk(retries))
        Pull.eval(info(errorLog(retries.size))) >>
          Stream
            .eval(fallback(failoverReq))
            .flatMap:
              case RouteResult.Found(resp) => resp.body
              case RouteResult.NotFound    => Stream.empty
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

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣"   -> primary,
    "Secondary 2️⃣" -> secondary
  )
