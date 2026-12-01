// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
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

  private def failoverErrors(
      body: Stream[IO, ResponseFrame],
      req: RPCRequest,
      fallback: Remote
  ): Stream[IO, ResponseFrame] =
    body.through(
      streams.passOrGroup[IO, ResponseFrame, WireRequest] {
        case e: ResponseFrame.Error => req.byID.get(e.id).toRight(e)
        case frame                  => Left(frame)
      } { retries =>
        val failoverBody =
          if retries.tail.isEmpty then RequestBody.single(retries.head)
          else RequestBody.multiple(retries)
        Stream.exec(info(errorLog(retries.size))) ++ fallback(req.copy(body = failoverBody))
      }
    )

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣"   -> primary,
    "Secondary 2️⃣" -> secondary
  )
