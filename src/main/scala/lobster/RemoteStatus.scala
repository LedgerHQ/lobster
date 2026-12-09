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
    p50LatencyMs: Long,
    p90LatencyMs: Long
):
  def errorRate: Double    = if total == 0L then 0.0 else errorCount.toDouble / total.toDouble
  def throttleRate: Double = if total == 0L then 0.0 else throttleCount.toDouble / total.toDouble

object TrafficSnapshot:
  val empty: TrafficSnapshot = TrafficSnapshot(0L, 0L, 0L, 0L, 0L)

/**
 * Pure, structurally monotonic status AST carrying observed facts only (liveness/readiness,
 * passive traffic metrics, circuit-breaker state, and composite child subtrees).
 *
 * Routing and availability decisions live in [[Check]] and [[remotes.SmartRouter]].
 */
enum RemoteStatus:
  case Leaf(
      liveness: Liveness,
      traffic: Option[TrafficSnapshot] = None,
      breaker: Option[BreakerState] = None
  )
  case Named(name: String, child: RemoteStatus)
  case All(children: List[RemoteStatus])
  case Any(children: List[RemoteStatus])

  def ||(other: RemoteStatus): RemoteStatus = (this, other) match
    case (RemoteStatus.Leaf(Liveness.AlwaysDisabled, None, None), r) => r
    case (l, RemoteStatus.Leaf(Liveness.AlwaysDisabled, None, None)) => l
    case (RemoteStatus.Any(ls), RemoteStatus.Any(rs))                => RemoteStatus.Any(ls ++ rs)
    case (RemoteStatus.Any(ls), r)                                   => RemoteStatus.Any(ls :+ r)
    case (l, RemoteStatus.Any(rs))                                   => RemoteStatus.Any(l :: rs)
    case (l, r)                                                      => RemoteStatus.Any(List(l, r))

  def &&(other: RemoteStatus): RemoteStatus = (this, other) match
    case (RemoteStatus.Leaf(Liveness.AlwaysEnabled, None, None), r) => r
    case (l, RemoteStatus.Leaf(Liveness.AlwaysEnabled, None, None)) => l
    case (RemoteStatus.All(ls), RemoteStatus.All(rs))               => RemoteStatus.All(ls ++ rs)
    case (RemoteStatus.All(ls), r)                                  => RemoteStatus.All(ls :+ r)
    case (l, RemoteStatus.All(rs))                                  => RemoteStatus.All(l :: rs)
    case (l, r)                                                     => RemoteStatus.All(List(l, r))

  def withProbe(up: Boolean, checkedAt: Option[Instant] = None): RemoteStatus = this match
    case leaf @ RemoteStatus.Leaf(Liveness.AlwaysEnabled, _, _) =>
      leaf.copy(liveness = Liveness.Probe(up, checkedAt))
    case RemoteStatus.Named(n, c) => RemoteStatus.Named(n, c.withProbe(up, checkedAt))
    case other                    => other && RemoteStatus.probe(up, checkedAt)

  def withTraffic(snapshot: TrafficSnapshot): RemoteStatus = this match
    case leaf @ RemoteStatus.Leaf(_, None, _) => leaf.copy(traffic = Some(snapshot))
    case RemoteStatus.Named(n, c)             => RemoteStatus.Named(n, c.withTraffic(snapshot))
    case other => other && RemoteStatus.Leaf(Liveness.AlwaysEnabled, traffic = Some(snapshot))

  def withBreaker(state: BreakerState): RemoteStatus = this match
    case leaf @ RemoteStatus.Leaf(_, _, None) => leaf.copy(breaker = Some(state))
    case RemoteStatus.Named(n, c)             => RemoteStatus.Named(n, c.withBreaker(state))
    case other => other && RemoteStatus.Leaf(Liveness.AlwaysEnabled, breaker = Some(state))

  def trafficSnapshots: List[TrafficSnapshot] = this match
    case leaf: RemoteStatus.Leaf  => leaf.traffic.toList
    case RemoteStatus.Named(_, c) => c.trafficSnapshots
    case RemoteStatus.All(cs)     => cs.flatMap(_.trafficSnapshots)
    case RemoteStatus.Any(cs)     => cs.flatMap(_.trafficSnapshots)

  def breakerStates: List[BreakerState] = this match
    case leaf: RemoteStatus.Leaf  => leaf.breaker.toList
    case RemoteStatus.Named(_, c) => c.breakerStates
    case RemoteStatus.All(cs)     => cs.flatMap(_.breakerStates)
    case RemoteStatus.Any(cs)     => cs.flatMap(_.breakerStates)

object RemoteStatus:
  given cats.kernel.Eq[RemoteStatus] = cats.kernel.Eq.fromUniversalEquals

  val alwaysEnabled: RemoteStatus  = RemoteStatus.Leaf(Liveness.AlwaysEnabled)
  val alwaysDisabled: RemoteStatus = RemoteStatus.Leaf(Liveness.AlwaysDisabled)

  def probe(up: Boolean, checkedAt: Option[Instant] = None): RemoteStatus =
    RemoteStatus.Leaf(Liveness.Probe(up, checkedAt))
