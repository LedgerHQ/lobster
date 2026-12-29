// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import lobster.Check.*

class Fallback(primary: Remote, secondary: Remote) extends Remote:

  override def apply(req: RPCRequest): ResponseStream =
    ResponseStream.eval(primary.healthCheck.get):
      case true  => primary(req)
      case false =>
        ResponseStream.eval(secondary.healthCheck.get):
          case true  => secondary(req)
          case false => Remote.unavailable(req.body.parsed)

  override val healthCheck: Check =
    primary.healthCheck || secondary.healthCheck

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣" -> primary,
    "Fallback ⚠"  -> secondary
  )
