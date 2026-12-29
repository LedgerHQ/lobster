// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import lobster.Check.*
import scribe.cats.io.*

object Failover:
  def apply(
      primary: Remote,
      secondary: Remote,
      mode: FailoverHealthMode = FailoverHealthMode.All,
      nonFailoverErrorCodes: Set[Int] = Set.empty,
      failoverOnEmptyResult: Boolean = true
  ): Failover =
    val hc = mode match
      case FailoverHealthMode.All => primary.healthCheck && secondary.healthCheck
      case FailoverHealthMode.Any => primary.healthCheck || secondary.healthCheck
    new Failover(primary, secondary, hc, nonFailoverErrorCodes, failoverOnEmptyResult)

class Failover(
    primary: Remote,
    secondary: Remote,
    override val healthCheck: Check,
    nonFailoverErrorCodes: Set[Int] = Set.empty,
    failoverOnEmptyResult: Boolean = true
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

  // The secondary is the last resort, so its health never prevents trying it.
  override def apply(req: RPCRequest): ResponseStream =
    ResponseStream.eval(primary.healthCheck.get):
      case false => secondary(req)
      case true  =>
        primary(req).recoverErrors(req, shouldFailover) { body =>
          ResponseStream.exec(info(errorLog(body.values.size))) ++ secondary(req.withBody(body))
        }

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣"   -> primary,
    "Secondary 2️⃣" -> secondary
  )
