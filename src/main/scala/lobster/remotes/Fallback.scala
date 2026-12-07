// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import fs2.Stream
import lobster.Check.*

class Fallback(primary: Remote, secondary: Remote) extends Remote:

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(primary.healthCheck.get)
      .flatMap:
        case true  => primary(req)
        case false =>
          Stream
            .eval(secondary.healthCheck.get)
            .flatMap:
              case true  => secondary(req)
              case false => Remote.unavailable(req.body.parsed)

  override val healthCheck: Check =
    primary.healthCheck || secondary.healthCheck

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣" -> primary,
    "Fallback ⚠"  -> secondary
  )
