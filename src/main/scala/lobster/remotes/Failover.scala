// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import fs2.Stream
import lobster.Check.*
import lobster.streams.groupAdjacentWhen
import scribe.cats.io.*

object Failover:
  def apply(
      primary: Remote,
      secondary: Remote,
      mode: FailoverHealthMode = FailoverHealthMode.All,
      nonFailoverErrorCodes: Set[Int] = Set.empty
  ): Failover =
    val hc = mode match
      case FailoverHealthMode.All => primary.healthCheck && secondary.healthCheck
      case FailoverHealthMode.Any => primary.healthCheck || secondary.healthCheck
    new Failover(primary, secondary, hc, nonFailoverErrorCodes)

class Failover(
    primary: Remote,
    secondary: Remote,
    override val healthCheck: Check,
    nonFailoverErrorCodes: Set[Int] = Set.empty
) extends Remote:

  // An error from the node whose JSON-RPC code is configured as non-failover is returned as-is.
  private def isNonFailover(err: ErrorContext): Boolean =
    nonFailoverErrorCodes.nonEmpty && err.source == ErrorSource.Node && (err.code match
      case Some(code) => nonFailoverErrorCodes.contains(code)
      case None       => false)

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
    body
      .filterNot:
        case ResponseFrame.ErrorHeader(_, err) => !isNonFailover(err)
        case ResponseFrame.ErrorBody(_, err)   => !isNonFailover(err)
        case _                                 => false
      .groupAdjacentWhen:
        case ResponseFrame.ErrorBodyEnd(_, _, err) => !isNonFailover(err)
        case _                                     => false
      .flatMap:
        case Left(frame)  => Stream.emit(frame)
        case Right(chunk) =>
          val retries = chunk.flatMap {
            case ResponseFrame.ErrorBodyEnd(_, Some(ctx), _) => fs2.Chunk.from(req.byID.get(ctx.value))
            case _                                           => fs2.Chunk.empty
          }
          if retries.isEmpty then Stream.empty
          else
            val failoverReq = req.copy(body = RequestBody.fromChunk(retries))
            Stream.exec(info(errorLog(retries.size))) ++ fallback(failoverReq)

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣"   -> primary,
    "Secondary 2️⃣" -> secondary
  )
