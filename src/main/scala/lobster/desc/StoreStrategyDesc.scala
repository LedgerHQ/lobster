// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import lobster.postgresql.PostgresUri
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration

final case class StoreBackpressureDesc(maxConcurrent: Int):
  def validate: Either[String, StoreBackpressureDesc] =
    Either.cond(maxConcurrent > 0, this, "Store backpressure needs maxConcurrent >= 1")

final case class StoreDesc(strategy: StoreStrategyDesc, backpressure: Option[StoreBackpressureDesc] = None)

sealed trait StoreStrategyDesc

object StoreStrategyDesc:
  case class Memory(maxBytes: Long) extends StoreStrategyDesc

  case class Postgresql(
      connectionUri: PostgresUri,
      network: String,
      table: String,
      maxConns: Int,
      readTimeout: FiniteDuration,
      writeTimeout: FiniteDuration
  ) extends StoreStrategyDesc:
    def validate: Either[String, Postgresql] =
      if network.isEmpty then Left("Postgresql needs a nonempty network")
      else if !table.matches("[A-Za-z_][A-Za-z0-9_]{0,62}") then Left("Invalid Postgresql table name")
      else if maxConns < 1 then Left("Postgresql needs maxConns >= 1")
      else if readTimeout <= Duration.Zero then Left("Postgresql needs a positive readTimeout")
      else if writeTimeout <= Duration.Zero then Left("Postgresql needs a positive writeTimeout")
      else Right(this)
