// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import java.time.Instant

enum Liveness:
  case AlwaysEnabled
  case AlwaysDisabled
  case Probe(up: Boolean, checkedAt: Option[Instant] = None)

enum BreakerState:
  case Closed
  case Open(openedAt: Instant)
  case HalfOpen

final case class TrafficSnapshot(
    total: Long,
    errorCount: Long,
    throttleCount: Long,
    emptyCount: Long,
    p50LatencyMs: Long,
    p90LatencyMs: Long
):
  def errorRate: Double    = if total == 0L then 0.0 else errorCount.toDouble / total.toDouble
  def throttleRate: Double = if total == 0L then 0.0 else throttleCount.toDouble / total.toDouble
  def emptyRate: Double    = if total == 0L then 0.0 else emptyCount.toDouble / total.toDouble

object TrafficSnapshot:
  val empty: TrafficSnapshot = TrafficSnapshot(0L, 0L, 0L, 0L, 0L, 0L)

/**
 * Declarative, structurally monotonic Health AST.
 *
 * `Health` only carries observations (liveness/readiness, passive traffic, circuit breaker,
 * and composite child subtrees). Routing decisions live in [[HealthPolicy]].
 */
enum Health:
  case Leaf(
      liveness: Liveness,
      traffic: Option[TrafficSnapshot] = None,
      breaker: Option[BreakerState] = None,
      tip: Option[TipObs] = None
  )
  case Named(name: String, child: Health)
  case All(children: List[Health])
  case Any(children: List[Health])

  def withProbe(up: Boolean, checkedAt: Option[Instant] = None): Health = this match
    case leaf @ Health.Leaf(Liveness.AlwaysEnabled, _, _, _) =>
      leaf.copy(liveness = Liveness.Probe(up, checkedAt))
    case Health.Named(n, c) => Health.Named(n, c.withProbe(up, checkedAt))
    case other              => Health.All(List(other, Health.probe(up, checkedAt)))

  def withTraffic(snapshot: TrafficSnapshot): Health = this match
    case leaf @ Health.Leaf(_, None, _, _) => leaf.copy(traffic = Some(snapshot))
    case Health.Named(n, c)                => Health.Named(n, c.withTraffic(snapshot))
    case other => Health.All(List(other, Health.Leaf(Liveness.AlwaysEnabled, traffic = Some(snapshot))))

  def withBreaker(state: BreakerState): Health = this match
    case leaf @ Health.Leaf(_, _, None, _) => leaf.copy(breaker = Some(state))
    case Health.Named(n, c)                => Health.Named(n, c.withBreaker(state))
    case other => Health.All(List(other, Health.Leaf(Liveness.AlwaysEnabled, breaker = Some(state))))

  def withTip(obs: TipObs): Health = this match
    case leaf: Health.Leaf =>
      val next = leaf.tip.fold(obs)(TipObs.merge(_, obs))
      leaf.copy(tip = Some(next))
    case Health.Named(n, c) => Health.Named(n, c.withTip(obs))
    case other              =>
      Health.All(List(other, Health.Leaf(Liveness.AlwaysEnabled, tip = Some(obs))))

  def mergedTip: Option[TipObs] = this match
    case leaf: Health.Leaf  => leaf.tip
    case Health.Named(_, c) => c.mergedTip
    case Health.All(cs)     => TipObs.mergeAll(cs.flatMap(_.mergedTip))
    case Health.Any(cs)     => TipObs.mergeAll(cs.flatMap(_.mergedTip))

  def trafficSnapshots: List[TrafficSnapshot] = this match
    case leaf: Health.Leaf  => leaf.traffic.toList
    case Health.Named(_, c) => c.trafficSnapshots
    case Health.All(cs)     => cs.flatMap(_.trafficSnapshots)
    case Health.Any(cs)     => cs.flatMap(_.trafficSnapshots)

  def breakerStates: List[BreakerState] = this match
    case leaf: Health.Leaf  => leaf.breaker.toList
    case Health.Named(_, c) => c.breakerStates
    case Health.All(cs)     => cs.flatMap(_.breakerStates)
    case Health.Any(cs)     => cs.flatMap(_.breakerStates)

object Health:
  val alwaysEnabled: Health  = Health.Leaf(Liveness.AlwaysEnabled)
  val alwaysDisabled: Health = Health.Leaf(Liveness.AlwaysDisabled)

  def probe(up: Boolean, checkedAt: Option[Instant] = None): Health =
    Health.Leaf(Liveness.Probe(up, checkedAt))
