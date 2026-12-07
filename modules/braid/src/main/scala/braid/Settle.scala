// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

import scala.annotation.tailrec

// @what: the only step that moves blocks between the zones. It reads keys, parents and heights, never a value.
// @why: geth's rule. A sealed height admits one block, so the other blocks at that height are lost. No memory, no walk up.
// @ref: @/docs/wip/2026-W42-braid-module-plan.md
private[braid] object Settle:

  // @what: the settled form of any Braid. The change is the whole Braid, so every block is a candidate.
  def normalize[K, S, O](b: Braid[K, S, O])(using Merge[S], Absorb[O, S]): Braid[K, S, O] =
    settleFrom(b, b.openZone.keys, b.sealedZone.keys, b.openZone.keys ++ b.sealedZone.keys)

  // @what: `normalize` of the union of a settled Braid and a change. It reads the change and the heights that it seals.
  // @why: a header then costs a few lookups, where a full `normalize` reads every open block.
  // @invariant: `a` is settled. The result equals `normalize` of the union, and it is settled too.
  def extend[K, S, O](a: Braid[K, S, O], b: Braid[K, S, O])(using Merge[S], Merge[O], Absorb[O, S]): Braid[K, S, O] =
    val fresh = b.openZone.keys ++ b.sealedZone.keys
    val u     = Braid(a.sealedZone.union(b.sealedZone), a.openZone.union(b.openZone))
    settleFrom(u, b.openZone.keys, b.sealedZone.keys, fresh ++ waitingFor(a, fresh))

  // @what: the roots of `a` whose missing parent the change brings. Their parent edge is new, so its heights need a check.
  // @why: a child that waits for its parent is a root, so the cost is O(roots), and the check does not depend on the order.
  private def waitingFor[K, S, O](a: Braid[K, S, O], fresh: Set[K]): Set[K] =
    a.openZone.roots.filter(r => a.openZone.parent(r).exists(fresh.contains)) ++
      a.sealedZone.roots.filter(r => a.sealedZone.parent(r).exists(fresh.contains))

  // @what: settles `u`. The other blocks of `u` are settled already, so only these new keys can change a zone.
  // @what: `newEdges` are the keys whose edge to their parent is new. Their heights are checked.
  private def settleFrom[K, S, O](u: Braid[K, S, O], newOpen: Set[K], newSealed: Set[K], newEdges: Set[K])(using
      Merge[S],
      Absorb[O, S]
  ): Braid[K, S, O] =
    checkHeights(u, newEdges)
    val moving = movesFrom(u, newOpen, newSealed)
    val moved  = if moving.isEmpty then u
    else Braid(u.sealedZone.absorb(u.openZone.only(moving))(summon[Absorb[O, S]].toSealed), u.openZone.retire(moving))
    Braid(moved.sealedZone, moved.openZone.retire(lostAmong(moved, newOpen, newSealed ++ moving)))

  // @what: the open blocks to seal. Rule 1 of Q3, from the new sealed blocks and the sealed children of new open blocks.
  // @why: in a settled Braid no sealed block has a live open parent. Only a new key can create one.
  private def movesFrom[K, S, O](u: Braid[K, S, O], newOpen: Set[K], newSealed: Set[K]): Set[K] =
    val inBoth         = newOpen.filter(u.sealedZone.keys.contains) ++ newSealed.filter(u.openZone.keys.contains)
    val sealedChildren = newOpen.flatMap: x =>
      u.openZone
        .node(x)
        .toSet
        .flatMap(n => u.sealedZone.atHeight(n.height + 1))
        .filter(s => u.sealedZone.parent(s).contains(x))
    (newSealed ++ sealedChildren ++ inBoth).foldLeft(inBoth)((acc, s) => walkDown(u, s, acc))

  // @what: the open blocks under k, down to the first block that is not live in the open zone.
  @tailrec
  private def walkDown[K, S, O](b: Braid[K, S, O], k: K, acc: Set[K]): Set[K] =
    val next = if b.sealedZone.keys.contains(k) then b.sealedZone.parent(k) else b.openZone.parent(k)
    next match
      case Some(p) if b.openZone.keys.contains(p) && !acc.contains(p) => walkDown(b, p, acc + p)
      case _                                                          => acc

  // @what: the lost blocks. A new open block at a sealed height, and the open blocks at a newly sealed height.
  // @invariant: lost means "at a sealed height, and not the sealed block". A child of a lost block waits for its own height.
  private def lostAmong[K, S, O](m: Braid[K, S, O], newOpen: Set[K], sealedNow: Set[K]): Set[K] =
    val atSealedHeights = sealedNow.flatMap(s => m.sealedZone.node(s).toSeq.flatMap(n => m.openZone.atHeight(n.height)))
    (newOpen.filter(m.openZone.keys.contains) ++ atSealedHeights).filter: x =>
      m.openZone.node(x).exists(n => m.sealedZone.atHeight(n.height).exists(_ != x))

  // @invariant: a block sits one height above its parent. The height rule and `gaps` read heights only.
  // @why: both callers take the height from the block number, so a break is a caller bug. It fails here, not later.
  private def checkHeights[K, S, O](u: Braid[K, S, O], keys: Set[K]): Unit =
    def nodeOf(k: K) = u.openZone.node(k).orElse(u.sealedZone.node(k))
    keys.foreach: k =>
      nodeOf(k).foreach: n =>
        Option
          .when(n.parent != k)(n.parent)
          .flatMap(nodeOf)
          .foreach: p =>
            require(p.height == n.height - 1, s"block $k at height ${n.height} has its parent at height ${p.height}")
