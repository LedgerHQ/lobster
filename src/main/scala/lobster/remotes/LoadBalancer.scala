// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Ref
import cats.syntax.all.*
import fs2.Stream
import lobster.*
import scala.annotation.tailrec

private final case class CachedSelection(
    healths: Vector[Health],
    eligible: Vector[Remote]
)

class LoadBalancer private (
    weightedRemotes: Vector[Remote],
    distinctRemotes: Vector[Remote],
    index: Ref[IO, Int],
    cache: Ref[IO, Option[CachedSelection]],
    policy: RoutingHealthPolicy
) extends Remote:
  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(select)
      .flatMap:
        case Some(remote) => remote(req)
        case None         => Remote.unavailable(req.body.parsed)

  override val healthCheck: Check =
    Check.anyOf(distinctRemotes.map(_.healthCheck))

  private def select: IO[Option[Remote]] =
    eligibleRemotes.flatMap: eligible =>
      if eligible.isEmpty then None.pure
      else index.updateAndGet(i => (i + 1) % eligible.size).map(i => Some(eligible(i)))

  /**
   * Memoizes `HealthPolicy.select` against the children's current [[Health]] snapshots: as long as
   * no child's `Health` value has changed, the hot path skips policy evaluation.
   */
  private def eligibleRemotes: IO[Vector[Remote]] =
    for
      currentHealths <- distinctRemotes.traverse(_.healthCheck.get)
      cached         <- cache.get
      eligible       <- cached match
        case Some(prev) if sameHealthSnapshots(prev.healths, currentHealths) =>
          IO.pure(prev.eligible)
        case _ =>
          val computed = computeEligible(currentHealths)
          cache.set(Some(CachedSelection(currentHealths, computed))).as(computed)
    yield eligible

  private def sameHealthSnapshots(a: Vector[Health], b: Vector[Health]): Boolean =
    a.size == b.size && a.indices.forall(i => (a(i) eq b(i)) || a(i) == b(i))

  private def computeEligible(healths: Vector[Health]): Vector[Remote] =
    val candidates = distinctRemotes.indices.toList.map(i => (distinctRemotes(i), healths(i)))
    val selected   = HealthPolicy.select(candidates, policy).toSet
    weightedRemotes.filter(selected.contains)

  override def dependencies: Map[String, Remote] =
    val grouped = weightedRemotes.groupBy(identity).view.mapValues(_.size).toList
    val total   = weightedRemotes.size.toDouble
    grouped.zipWithIndex.map { case ((remote, count), idx) =>
      val percentage = (count / total * 100).round.toInt
      val label      = s"${percentage}%" + ("\u200B" * idx)
      label -> remote
    }.toMap

object LoadBalancer:

  def roundRobin(remotes: List[Remote], policy: RoutingHealthPolicy = RoutingHealthPolicy.default): IO[LoadBalancer] =
    apply(remotes.map(_ -> 1).toMap, policy)

  def apply(remotes: Map[Remote, Int], policy: RoutingHealthPolicy = RoutingHealthPolicy.default): IO[LoadBalancer] =
    val distinct = remotes.keys.toVector
    val weighted = makeList(remotes).toVector
    for
      idx   <- Ref.of[IO, Int](0)
      cache <- Ref.of[IO, Option[CachedSelection]](None)
    yield new LoadBalancer(weighted, distinct, idx, cache, policy)

  private def makeList(remotes: Map[Remote, Int]): List[Remote] =
    normalizeWeights(remotes)
      .flatMap((remote, weight) => LazyList.fill(weight)(remote))
      .toList

  private def normalizeWeights[K](remotes: Map[K, Int]): Map[K, Int] =
    if remotes.isEmpty then Map.empty
    else
      @tailrec
      def gcd(a: Int, b: Int): Int = if b == 0 then a else gcd(b, a % b)
      val theGcd                   = remotes.values.reduce(gcd)
      remotes.view.mapValues(_ / theGcd).toMap

end LoadBalancer
