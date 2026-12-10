// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Ref
import cats.syntax.all.*
import fs2.Stream
import scala.annotation.tailrec

/**
 * Static weighted round-robin [[LoadBalancerStrategy]].
 */
class WeightedRoundRobin private (expanded: List[Remote], index: Ref[IO, Int]) extends LoadBalancerStrategy:

  override val remotes: Iterable[Remote] = expanded

  override def select: IO[Option[RPCRequest => Stream[IO, ResponseFrame]]] =
    healthyRemotes.flatMap:
      case Nil     => None.pure
      case healthy => index.updateAndGet(i => (i + 1) % healthy.size).map(i => healthy.get(i).map(r => r.apply))

  private def healthyRemotes: IO[List[Remote]] =
    expanded.traverseFilter(remote => remote.healthCheck.get.map(b => Option.when(b)(remote)))

  override def dependencies: Map[String, Remote] =
    val grouped = expanded.groupBy(identity).view.mapValues(_.size).toList
    val total   = expanded.size.toDouble
    grouped.zipWithIndex.map { case ((remote, count), idx) =>
      val percentage = (count / total * 100).round.toInt
      val label      = s"${percentage}%" + ("\u200B" * idx)
      label -> remote
    }.toMap

object WeightedRoundRobin:

  def make(remotes: Map[Remote, Int]): IO[WeightedRoundRobin] =
    Ref.of[IO, Int](0).map(new WeightedRoundRobin(makeList(remotes), _))

  private def makeList(remotes: Map[Remote, Int]): List[Remote] =
    normalizeWeights(remotes)
      .flatMap((remote, weight) => LazyList.fill(weight)(remote))
      .toList

  private def normalizeWeights(remotes: Map[Remote, Int]): Map[Remote, Int] =
    @tailrec
    def gcd(a: Int, b: Int): Int = if b == 0 then a else gcd(b, a % b)
    val theGcd                   = remotes.values.reduce(gcd)
    remotes.view.mapValues(_ / theGcd).toMap
