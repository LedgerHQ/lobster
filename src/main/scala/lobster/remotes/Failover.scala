// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.IO
import fs2.Pull
import fs2.Stream
import lobster.Check.*
import scribe.cats.io.*

object Failover:
  def apply(primary: Remote, secondary: Remote, mode: FailoverHealthMode = FailoverHealthMode.All): Failover =
    val hc = mode match
      case FailoverHealthMode.All => primary.healthCheck && secondary.healthCheck
      case FailoverHealthMode.Any => primary.healthCheck || secondary.healthCheck
    new Failover(primary, secondary, hc)

class Failover(primary: Remote, secondary: Remote, override val healthCheck: Check) extends Remote:

  private def errorLog(size: Int): String =
    s"JRPC Failover: $size errors found, dispatching to secondary remote"

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(primary.healthCheck.get)
      .flatMap:
        case false =>
          Stream
            .eval(secondary.healthCheck.get)
            .flatMap:
              case true  => secondary(req)
              case false => Remote.unavailable(req.body)
        case true =>
          Stream
            .eval(secondary.healthCheck.get)
            .flatMap:
              case true  => failoverErrors(primary(req), req, secondary)
              case false => primary(req)

  /**
   * Walks the primary frame stream, forwarding non-error frames immediately without buffering
   * (preserving streaming for large responses) and collecting failed requests to replay in a
   * single call to `fallback` once the primary stream finishes.
   */
  private def failoverErrors(
      body: Stream[IO, ResponseFrame],
      req: RPCRequest,
      fallback: Remote
  ): Stream[IO, ResponseFrame] =
    def go(s: Stream[IO, ResponseFrame], retries: List[WireRequest]): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons1.flatMap:
        case Some((e: ResponseFrame.Error, rest)) =>
          val nextRetries = req.byID.get(e.id).fold(retries)(_ :: retries)
          go(rest, nextRetries)
        case Some((frame, rest)) =>
          Pull.output1(frame) >> go(rest, retries)
        case None =>
          NonEmptyList.fromList(retries.reverse) match
            case None      => Pull.done
            case Some(nel) =>
              val failoverBody =
                if nel.tail.isEmpty then RequestBody.single(nel.head)
                else RequestBody.multiple(nel)
              val failoverReq = req.copy(body = failoverBody)
              Pull.eval(info(errorLog(nel.size))) >> fallback(failoverReq).pull.echo

    go(body, Nil).stream

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣"   -> primary,
    "Secondary 2️⃣" -> secondary
  )
