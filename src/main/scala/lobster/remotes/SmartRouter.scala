// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.ResourceIO
import cats.syntax.all.*
import fs2.Stream
import scala.concurrent.duration.*

private final case class ScoredCandidate(
    remote: Remote,
    up: Boolean,
    withinThresholds: Boolean,
    score: Double
)

/**
 * Health- and traffic-aware pool [[Remote]] that observes its peers (reusing any peer already
 * wrapped in an [[Observer]], and auto-wrapping others), ranks them in the background from their
 * probe [[Check]] and [[Observer.TrafficStats]], and chains the top `maxAttempts` peers with
 * [[Failover]].
 *
 * The hot path (`apply`) reads the pre-built failover chain via a single O(1) `Ref.get`.
 */
class SmartRouter private (
    peers: Vector[Observer],
    activeRemoteRef: Ref[IO, Remote]
) extends Remote:

  override val healthCheck: Check = Check.anyOf(peers.map(_.healthCheck))

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream.eval(activeRemoteRef.get).flatMap(_(req))

  override def dependencies: Map[String, Remote] =
    peers.zipWithIndex.map { case (peer, idx) => s"Peer ${idx + 1}" -> peer }.toMap

object SmartRouter:

  private val unavailableRemote: Remote = new Remote:
    override val healthCheck: Check                                = Check.never
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] = Remote.unavailable(req.body.parsed)

  def make(
      remotes: List[Remote],
      maxErrorRate: Double = 0.5,
      maxThrottleRate: Double = 0.8,
      gracefulFallback: Boolean = true,
      maxAttempts: Int = 2,
      nonFailoverErrorCodes: Set[Int] = Set.empty,
      failoverOnEmptyResult: Boolean = true,
      windowTtl: FiniteDuration = 60.seconds,
      refreshInterval: FiniteDuration = 250.millis
  ): ResourceIO[SmartRouter] =
    val attempts = math.max(1, maxAttempts)

    def buildChain(ordered: Vector[Remote]): Remote =
      val top = ordered.take(attempts)
      if top.isEmpty then unavailableRemote
      else
        top.reduceRight((primary, secondary) =>
          Failover(
            primary = primary,
            secondary = secondary,
            mode = FailoverHealthMode.Any,
            nonFailoverErrorCodes = nonFailoverErrorCodes,
            failoverOnEmptyResult = failoverOnEmptyResult
          )
        )

    for
      peers <- remotes.toVector.traverse:
        case obs: Observer => Resource.pure[IO, Observer](obs)
        case other         => Observer.make(other, windowTtl = windowTtl, refreshInterval = refreshInterval)
      computeActive = peers
        .traverse(p => (p.healthCheck.get, p.stats.get).mapN((up, stats) => (p: Remote, up, stats)))
        .map(candidates => buildChain(rank(candidates, maxErrorRate, maxThrottleRate, gracefulFallback)))
      initial         <- computeActive.toResource
      activeRemoteRef <- Ref.of[IO, Remote](initial).toResource
      triggers = Stream(
        Stream.emits(peers.map(_.healthCheck.discrete.drop(1).void)).parJoinUnbounded,
        Stream.emits(peers.map(_.stats.discrete.drop(1).void)).parJoinUnbounded,
        Stream.awakeEvery[IO](refreshInterval).void
      ).parJoinUnbounded
      _ <- triggers
        .evalMap(_ => computeActive.flatMap(activeRemoteRef.set))
        .compile
        .drain
        .background
        .void
    yield new SmartRouter(peers, activeRemoteRef)

  private[remotes] def rank(
      candidates: Vector[(Remote, Boolean, Observer.TrafficStats)],
      maxErrorRate: Double,
      maxThrottleRate: Double,
      gracefulFallback: Boolean
  ): Vector[Remote] =
    if candidates.isEmpty then Vector.empty
    else
      val scored = candidates.map: (remote, up, stats) =>
        val errorRate    = stats.errorRate
        val throttleRate = stats.throttleRate

        val withinThresholds =
          up &&
            errorRate <= maxErrorRate &&
            throttleRate <= maxThrottleRate

        val penalty =
          errorRate * 100.0 +
            throttleRate * 50.0 +
            (stats.p90Ms.toDouble / 1000.0)

        ScoredCandidate(remote, up = up, withinThresholds = withinThresholds, score = penalty)

      val preferred = scored.filter(_.withinThresholds).sortBy(_.score).map(_.remote)
      if preferred.nonEmpty then preferred
      else if gracefulFallback then scored.filter(_.up).sortBy(_.score).map(_.remote)
      else Vector.empty
