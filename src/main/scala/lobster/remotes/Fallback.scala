// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.syntax.all.*
import lobster.Check.*
import lobster.HttpRequest
import lobster.Remote

class Fallback(primary: Remote, secondary: Remote) extends Remote:

  override def apply(req: HttpRequest): IO[RouteResult] =
    primary.healthCheck.get.flatMap:
      case true  => primary(req)
      case false =>
        secondary.healthCheck.get.flatMap:
          case true  => secondary(req)
          case false => RouteResult.NotFound.pure

  override val healthCheck: Check =
    primary.healthCheck || secondary.healthCheck

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣" -> primary,
    "Fallback ⚠"  -> secondary
  )
