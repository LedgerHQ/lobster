// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import fs2.Stream

class Fallback(
    primary: Remote,
    secondary: Remote,
    policy: RoutingHealthPolicy = RoutingHealthPolicy.default
) extends Remote:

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
        if selected.contains(Branch.Primary) then primary(req)
        else if selected.contains(Branch.Secondary) then secondary(req)
        else Remote.unavailable(req.body.parsed)

  override val healthCheck: Check =
    primary.healthCheck || secondary.healthCheck

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣" -> primary,
    "Fallback ⚠"  -> secondary
  )

object Fallback:
  def apply(primary: Remote, secondary: Remote): Fallback =
    new Fallback(primary, secondary)

  def apply(
      primary: Remote,
      secondary: Remote,
      policy: RoutingHealthPolicy
  ): Fallback =
    new Fallback(primary, secondary, policy)
