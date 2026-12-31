// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

final case class StoreDesc(strategy: StoreStrategyDesc, backpressure: Option[BackpressureStrategyDesc] = None)

sealed trait StoreStrategyDesc

object StoreStrategyDesc:
  case class Memory(maxBytes: Long) extends StoreStrategyDesc
