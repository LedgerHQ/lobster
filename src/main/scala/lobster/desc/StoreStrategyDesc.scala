// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

final case class StoreBackpressureDesc(maxConcurrent: Int):
  def validate: Either[String, StoreBackpressureDesc] =
    Either.cond(maxConcurrent > 0, this, "Store backpressure needs maxConcurrent >= 1")

final case class StoreDesc(strategy: StoreStrategyDesc, backpressure: Option[StoreBackpressureDesc] = None)

sealed trait StoreStrategyDesc

object StoreStrategyDesc:
  case class Memory(maxBytes: Long) extends StoreStrategyDesc
