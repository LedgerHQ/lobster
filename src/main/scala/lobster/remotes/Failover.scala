// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import fs2.Chunk
import fs2.Stream
import lobster.streams.groupAdjacentWhen
import scribe.cats.io.*

object Failover:
  def apply(
      primary: Remote,
      secondary: Remote,
      mode: FailoverHealthMode = FailoverHealthMode.All,
      nonFailoverErrorCodes: Set[Int] = Set.empty,
      failoverOnEmptyResult: Boolean = true,
      policy: RoutingHealthPolicy = RoutingHealthPolicy.default
  ): Failover =
    val hc = mode match
      case FailoverHealthMode.All => primary.healthCheck && secondary.healthCheck
      case FailoverHealthMode.Any => primary.healthCheck || secondary.healthCheck
    new Failover(primary, secondary, hc, nonFailoverErrorCodes, failoverOnEmptyResult, policy)

class Failover(
    primary: Remote,
    secondary: Remote,
    override val healthCheck: Check,
    nonFailoverErrorCodes: Set[Int] = Set.empty,
    failoverOnEmptyResult: Boolean = true,
    policy: RoutingHealthPolicy = RoutingHealthPolicy.default
) extends Remote:

  // An error whose JSON-RPC code is configured as non-failover is returned as-is.
  // Empty results (`result: null`) only fail over when `failoverOnEmptyResult` is enabled.
  private val shouldFailover: ErrorContext => Boolean =
    err =>
      err.source match
        case ErrorSource.EmptyResult => failoverOnEmptyResult
        case _                       =>
          if nonFailoverErrorCodes.isEmpty then true
          else
            err.code match
              case Some(code) => !nonFailoverErrorCodes.contains(code)
              case None       => true

  private def errorLog(size: Int): String =
    s"JRPC Failover: $size errors found, dispatching to secondary remote"

  private enum Branch:
    case Primary, Secondary

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(
        for
          hPrimary   <- primary.healthCheck.get
          hSecondary <- secondary.healthCheck.get
        yield HealthPolicy
          .select(List((Branch.Primary, hPrimary), (Branch.Secondary, hSecondary)), policy)
          .toSet
      )
      .flatMap: selected =>
        (selected.contains(Branch.Primary), selected.contains(Branch.Secondary)) match
          case (true, true)   => failoverErrors(primary(req), req, secondary)
          case (true, false)  => primary(req)
          case (false, true)  => secondary(req)
          case (false, false) => Remote.unavailable(req.body.parsed)

  private def failoverErrors(
      body: Stream[IO, ResponseFrame],
      req: RPCRequest,
      fallback: Remote
  ): Stream[IO, ResponseFrame] =
    body
      .groupAdjacentWhen:
        case ResponseFrame.ErrorHeader(_, err)     => shouldFailover(err)
        case ResponseFrame.ErrorBody(_, err)       => shouldFailover(err)
        case ResponseFrame.ErrorBodyEnd(_, _, err) => shouldFailover(err)
        case _                                     => false
      .chunks
      .flatMap: chunk =>
        if chunk.forall(_.isLeft) then Stream.chunk(chunk.collect { case Left(frame) => frame })
        else
          Stream
            .chunk(chunk)
            .flatMap:
              case Left(frame)     => Stream.emit(frame)
              case Right(errChunk) =>
                val retries = errChunk.flatMap {
                  case ResponseFrame.ErrorBodyEnd(_, Some(ctx), _) => Chunk.from(req.byID.get(ctx.value))
                  case _                                           => Chunk.empty
                }
                if retries.isEmpty then Stream.chunk(errChunk)
                else
                  val failoverBody =
                    if retries.size == 1 then RequestBody.single(retries(0))
                    else RequestBody.fromChunk(retries)
                  Stream.exec(info(errorLog(retries.size))) ++ fallback(req.withBody(failoverBody))

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣"   -> primary,
    "Secondary 2️⃣" -> secondary
  )
