// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

final case class RoutingHealthPolicy(
    maxErrorRate: Double = 0.5,
    maxThrottleRate: Double = 0.8,
    maxEmptyRate: Option[Double] = None,
    gracefulFallback: Boolean = true
)

object RoutingHealthPolicy:
  val default: RoutingHealthPolicy = RoutingHealthPolicy()

final case class CandidateScore[A](
    item: A,
    hardHealthy: Boolean,
    softHealthy: Boolean,
    score: Double
)

/**
 * Pure decision interpreter over the [[Health]] AST.
 *
 * All routing and probe decisions live here so [[Health]] stays strictly observational.
 */
object HealthPolicy:

  /**
   * Hard liveness & circuit-breaker projection used by `/admin/probes/health`, `Failover`,
   * `Fallback`, and `Flowchart`.
   */
  def isAvailable(health: Health): Boolean = health match
    case Health.Leaf(liveness, _, breaker) =>
      val live = liveness match
        case Liveness.AlwaysEnabled  => true
        case Liveness.AlwaysDisabled => false
        case Liveness.Probe(up, _)   => up
      val breakerAllows = breaker match
        case Some(_: BreakerState.Open) => false
        case _                          => true
      live && breakerAllows
    case Health.Named(_, child) => isAvailable(child)
    case Health.All(children)   => children.forall(isAvailable)
    case Health.Any(children)   => children.exists(isAvailable)

  /**
   * Evaluates a group of candidate remotes against their [[Health]] ASTs and a
   * [[RoutingHealthPolicy]].
   *
   * Returns candidates ordered best-first. If `policy.gracefulFallback` is true and every
   * hard-healthy candidate breaches a soft threshold, the hard-healthy candidates are returned
   * sorted by score rather than dropping all traffic.
   */
  def select[A](
      candidates: List[(A, Health)],
      policy: RoutingHealthPolicy
  ): List[A] =
    if candidates.isEmpty then Nil
    else
      val scored: List[CandidateScore[A]] = candidates.map: (item, health) =>
        val hardOk       = isAvailable(health)
        val traffic      = health.trafficSnapshots
        val errorRate    = if traffic.isEmpty then 0.0 else traffic.map(_.errorRate).max
        val throttleRate = if traffic.isEmpty then 0.0 else traffic.map(_.throttleRate).max
        val emptyRate    = if traffic.isEmpty then 0.0 else traffic.map(_.emptyRate).max
        val p90Latency   = if traffic.isEmpty then 0L else traffic.map(_.p90LatencyMs).max

        val softOk =
          hardOk &&
            errorRate <= policy.maxErrorRate &&
            throttleRate <= policy.maxThrottleRate &&
            policy.maxEmptyRate.forall(emptyRate <= _)

        val penalty =
          errorRate * 100.0 +
            throttleRate * 50.0 +
            emptyRate * 20.0 +
            (p90Latency.toDouble / 1000.0)

        CandidateScore(item, hardHealthy = hardOk, softHealthy = softOk, score = penalty)

      val fullyHealthy = scored.filter(_.softHealthy).sortBy(_.score).map(_.item)
      if fullyHealthy.nonEmpty then fullyHealthy
      else if policy.gracefulFallback then scored.filter(_.hardHealthy).sortBy(_.score).map(_.item)
      else Nil
