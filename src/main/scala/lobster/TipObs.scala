// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import braid.Braid
import braid.Merge
import braid.cut
import braid.forest.Chain
import braid.join
import cats.effect.IO
import java.time.Instant

opaque type RemoteId = String
object RemoteId:
  private val counter                        = new java.util.concurrent.atomic.AtomicLong(0L)
  def apply(value: String): RemoteId         = value
  def fresh: IO[RemoteId]                    = IO(RemoteId(s"remote-${counter.incrementAndGet()}"))
  extension (id: RemoteId) def value: String = id

final case class TipWitness(key: String, height: Long, observedAt: Instant)
final case class SealedWitness(key: String, parent: String, height: Long)
final case class HeightWitness(height: Long, observedAt: Instant)

final case class RemoteTipStatus(
    height: Long,
    lag: Long,
    isOnLostFork: Boolean,
    hasConflict: Boolean
)

/**
 * Closed, mergeable tip-progress observation attached to [[Health]].
 *
 *   - [[TipObs.Forest]] tracks contiguous `(key, parent, height)` chains via `braid` for lag,
 *     finality, and fork/conflict detection (e.g. EVM `eth_getBlockByNumber`, Cosmos `/block`).
 *     Sealed reports are aggregated per `(remote, height)` and promoted by quorum in
 *     [[statusByRemote]] / [[conflictingRemotes]] so merge order never lets a minority wrong-chain
 *     node override canonical peers.
 *   - [[TipObs.Height]] tracks scalar monotonic progress (e.g. Solana `getSlot`, Bitcoin
 *     `getblockcount`, EVM `eth_blockNumber`) including sparse/non-contiguous slot sequences.
 */
enum TipObs:
  case Forest(
      braid: Braid[String, Set[RemoteId], Set[RemoteId]],
      latestByRemote: Map[RemoteId, TipWitness],
      sealedByRemote: Map[RemoteId, Map[Long, SealedWitness]] = Map.empty,
      conflicts: Set[RemoteId] = Set.empty
  )
  case Height(
      latestByRemote: Map[RemoteId, HeightWitness]
  )

object TipObs:

  given Merge[Set[RemoteId]] = _ union _

  val emptyForest: TipObs.Forest =
    TipObs.Forest(
      braid = Braid.of(Chain.empty[String], braid.forest.Forest.empty[String]),
      latestByRemote = Map.empty
    )

  def singleOpen(
      remoteId: RemoteId,
      key: String,
      parent: String,
      height: Long,
      observedAt: Instant
  ): TipObs.Forest =
    TipObs.Forest(
      braid = Braid.of(
        Chain.empty[String],
        braid.forest.Forest.one(key, parent, height, Set(remoteId))
      ),
      latestByRemote = Map(remoteId -> TipWitness(key, height, observedAt))
    )

  def singleSealed(
      remoteId: RemoteId,
      key: String,
      parent: String,
      height: Long
  ): TipObs.Forest =
    TipObs.Forest(
      braid = Braid.of(Chain.empty[String], braid.forest.Forest.empty[String]),
      latestByRemote = Map.empty,
      sealedByRemote = Map(remoteId -> Map(height -> SealedWitness(key, parent, height)))
    )

  def singleHeight(remoteId: RemoteId, height: Long, observedAt: Instant): TipObs.Height =
    TipObs.Height(Map(remoteId -> HeightWitness(height, observedAt)))

  extension (a: TipObs.Forest)

    /**
     * Merges two forest observations via `braid.join` on the open zone and order-independent
     * aggregation of `sealedByRemote`.
     *
     * If `join` rejects a height violation, `a.braid` is kept and the incompatible remotes are
     * recorded in `conflicts` so [[HealthPolicy]] excludes them.
     */
    def merge(b: TipObs.Forest): TipObs.Forest =
      val mergedLatest = b.latestByRemote.foldLeft(a.latestByRemote):
        case (acc, (rid, w)) =>
          acc.updatedWith(rid):
            case Some(prev) if prev.observedAt.isAfter(w.observedAt) => Some(prev)
            case _                                                   => Some(w)
      val mergedSealed = b.sealedByRemote.foldLeft(a.sealedByRemote):
        case (acc, (rid, byHeight)) =>
          acc.updatedWith(rid):
            case Some(prev) => Some(prev ++ byHeight)
            case None       => Some(byHeight)
      val baseConflicts = a.conflicts union b.conflicts
      try TipObs.Forest(a.braid.join(b.braid), mergedLatest, mergedSealed, baseConflicts)
      catch
        case _: IllegalArgumentException =>
          val bRemotes =
            b.latestByRemote.keySet ++
              b.sealedByRemote.keySet ++
              b.braid.sealedZone.keys.flatMap(k => b.braid.sealedZone.node(k).map(_.value).getOrElse(Set.empty)) ++
              b.braid.openZone.keys.flatMap(k => b.braid.openZone.node(k).map(_.value).getOrElse(Set.empty))
          TipObs.Forest(a.braid, mergedLatest, mergedSealed, baseConflicts union bRemotes)

    /**
     * Bounds memory to `[tip - window, ..]` using `braid.cut`. Works even under sparse polling.
     */
    def bounded(window: Long): TipObs.Forest =
      val sealedHeights = a.sealedByRemote.values.flatMap(_.keys)
      val highest       =
        (a.braid.openZone.highestHeight ++ a.braid.sealedZone.highestHeight ++
          a.latestByRemote.values.map(_.height) ++ sealedHeights).maxOption
      highest match
        case None      => a
        case Some(tip) =>
          val floor        = math.max(0L, tip - window)
          val prunedSealed = a.sealedByRemote.view
            .mapValues(_.filter { case (h, _) => h >= floor })
            .filter(_._2.nonEmpty)
            .toMap
          a.copy(braid = a.braid.cut(floor), sealedByRemote = prunedSealed)

    /**
     * Quorum-backed canonical sealed key per height, computed independently of merge order.
     */
    private[lobster] def quorumSealed(minCorroboration: Int): Map[Long, String] =
      val effective = math.max(1, minCorroboration)
      val byHeight  = a.sealedByRemote.toList
        .flatMap { case (rid, m) =>
          m.values.map(w => (w.height, w.key, rid))
        }
        .groupBy(_._1)

      byHeight.flatMap: (height, entries) =>
        val countsByKey = entries.groupBy(_._2).view.mapValues(_.map(_._3).toSet.size).toMap
        val quorumKeys  = countsByKey.filter(_._2 >= effective)
        if quorumKeys.size == 1 then Some(height -> quorumKeys.head._1)
        else None

  extension (a: TipObs.Height)

    def merge(b: TipObs.Height): TipObs.Height =
      val merged = b.latestByRemote.foldLeft(a.latestByRemote):
        case (acc, (rid, w)) =>
          acc.updatedWith(rid):
            case Some(prev) if prev.observedAt.isAfter(w.observedAt) => Some(prev)
            case _                                                   => Some(w)
      TipObs.Height(merged)

  extension (obs: TipObs)

    def remoteIds: Set[RemoteId] = obs match
      case f: TipObs.Forest => f.latestByRemote.keySet ++ f.sealedByRemote.keySet ++ f.conflicts
      case h: TipObs.Height => h.latestByRemote.keySet

    /**
     * Corroborated, outlier-resistant reference height:
     *   - For [[TipObs.Forest]]: highest open node with at least `minCorroboration` reporters,
     *     falling back to the `minCorroboration`-th highest reported height across peers (so a
     *     single rogue peer reporting an arbitrarily large height cannot pull the reference
     *     ahead when sparse polling produces no corroborated leaf).
     *   - For [[TipObs.Height]]: `minCorroboration`-th highest reported height (falling back to
     *     the highest when fewer peers report).
     */
    def referenceHeight(minCorroboration: Int = 2): Option[Long] =
      val effective = math.max(1, minCorroboration)
      obs match
        case f: TipObs.Forest =>
          val corroboratedNodeHeight: Option[Long] =
            f.braid.openZone.keys
              .flatMap(f.braid.openZone.node)
              .filter(_.value.size >= effective)
              .map(_.height)
              .maxOption
          val peerHeights =
            f.latestByRemote.values.map(_.height).toVector.sorted(using Ordering.Long.reverse)
          val kthPeerHeight =
            peerHeights.drop(effective - 1).headOption.orElse(peerHeights.headOption)
          corroboratedNodeHeight
            .orElse(kthPeerHeight)
            .orElse(f.braid.openZone.highestHeight)
            .orElse(f.braid.sealedZone.highestHeight)
        case h: TipObs.Height =>
          val sorted = h.latestByRemote.values.map(_.height).toVector.sorted(using Ordering.Long.reverse)
          sorted.drop(effective - 1).headOption.orElse(sorted.headOption)

    /**
     * All remotes that have a direct merge conflict or disagree with a quorum-backed canonical
     * sealed key at any height (including remotes whose open probe failed).
     */
    def conflictingRemotes(minCorroboration: Int = 2): Set[RemoteId] = obs match
      case f: TipObs.Forest =>
        val canonical      = f.quorumSealed(minCorroboration)
        val sealedMismatch = f.sealedByRemote.collect {
          case (rid, byHeight) if byHeight.exists { case (h, w) => canonical.get(h).exists(_ != w.key) } => rid
        }.toSet
        f.conflicts union sealedMismatch
      case _: TipObs.Height => Set.empty

    def statusByRemote(minCorroboration: Int = 2): Map[RemoteId, RemoteTipStatus] =
      val ref = obs.referenceHeight(minCorroboration)
      obs match
        case f: TipObs.Forest =>
          val canonical = f.quorumSealed(minCorroboration)
          val conflicts = obs.conflictingRemotes(minCorroboration)
          f.latestByRemote.map: (rid, witness) =>
            val atSealed = canonical.get(witness.height).toSet ++ f.braid.sealedZone.atHeight(witness.height)
            val lostFork = atSealed.nonEmpty && !atSealed.contains(witness.key)
            val lag      = ref.fold(0L)(r => math.max(0L, r - witness.height))
            rid -> RemoteTipStatus(
              height = witness.height,
              lag = lag,
              isOnLostFork = lostFork,
              hasConflict = conflicts.contains(rid)
            )
        case h: TipObs.Height =>
          h.latestByRemote.map: (rid, witness) =>
            val lag = ref.fold(0L)(r => math.max(0L, r - witness.height))
            rid -> RemoteTipStatus(
              height = witness.height,
              lag = lag,
              isOnLostFork = false,
              hasConflict = false
            )

  def merge(a: TipObs, b: TipObs): TipObs = (a, b) match
    case (fa: TipObs.Forest, fb: TipObs.Forest) => fa.merge(fb)
    case (ha: TipObs.Height, hb: TipObs.Height) => ha.merge(hb)
    case (f: TipObs.Forest, _)                  => f
    case (_, f: TipObs.Forest)                  => f

  def mergeAll(items: List[TipObs]): Option[TipObs] =
    items.reduceOption(merge)
