// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import scala.concurrent.duration.*

sealed trait LoadBalancerStrategyDesc

object LoadBalancerStrategyDesc:
  case class WeightedRoundRobin(remotes: List[WeightedRemote]) extends LoadBalancerStrategyDesc
  case class PeakEwma(
      remotes: List[RemoteDesc],
      decay: FiniteDuration = 10.seconds,
      nonErrorHttpStatusCodes: List[Int] = Nil,
      jrpcErrorCodes: List[Int] = Nil
  ) extends LoadBalancerStrategyDesc
