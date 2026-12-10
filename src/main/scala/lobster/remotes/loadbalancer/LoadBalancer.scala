// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import fs2.Stream
import scala.concurrent.duration.*

/**
 * Distributes RPC requests across a pool of remotes using a pluggable [[LoadBalancerStrategy]].
 *
 * The pool is considered healthy as long as at least one peer's [[Check]] is `true`.
 */
class LoadBalancer(strategy: LoadBalancerStrategy) extends Remote:

  override val healthCheck: Check = Check.anyOf(strategy.remotes.map(_.healthCheck))

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(strategy.select)
      .flatMap:
        case Some(dispatch) => dispatch(req)
        case None           => Remote.unavailable(req.body.parsed)

  override def dependencies: Map[String, Remote] = strategy.dependencies

object LoadBalancer:

  def weightedRoundRobin(remotes: Map[Remote, Int]): IO[LoadBalancer] =
    WeightedRoundRobin.make(remotes).map(new LoadBalancer(_))

  def peakEwma(
      remotes: List[Remote],
      decay: FiniteDuration = 10.seconds,
      defaultRtt: FiniteDuration = 30.millis
  ): IO[LoadBalancer] =
    PeakEwma.make(remotes, decay = decay, defaultRtt = defaultRtt).map(new LoadBalancer(_))

end LoadBalancer
