// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import scala.concurrent.duration.*

sealed trait LoadBalancerStrategyDesc

object LoadBalancerStrategyDesc:
  case object WeightedRoundRobin extends LoadBalancerStrategyDesc
  case class PeakEwma(
      decay: FiniteDuration = 10.seconds,
      nonErrorHttpStatusCodes: List[Int] = Nil,
      jrpcErrorCodes: List[Int] = Nil
  ) extends LoadBalancerStrategyDesc
