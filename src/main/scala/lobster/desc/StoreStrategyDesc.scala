// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import scala.concurrent.duration.FiniteDuration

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
  ) extends StoreStrategyDesc
