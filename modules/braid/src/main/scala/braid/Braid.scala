// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

import scala.annotation.tailrec

// @what: a sealed zone and an open zone of keys K. S is the sealed value, O the open value.
// @invariant: every Braid outside package braid is settled, as only `Braid.of` builds one. `join` relies on it.
// @invariant: the sealed zone holds at most one key per height (trust of Q1). `Settle` keeps it true.
final case class Braid[K, +S, +O] private[braid] (sealedZone: Zone[K, S], openZone: Zone[K, O])

// @what: a Braid with one zone. Nothing has no value, so the sealed zone stays empty, and no key ever moves or loses.
type Strand[K, +A] = Braid[K, Nothing, A]

object Braid:

  // @what: the settled Braid of two zones. Every key is new, so this reads them all, once.
  def of[K, S, O](sealedZone: Zone[K, S], openZone: Zone[K, O])(using Merge[S], Absorb[O, S]): Braid[K, S, O] =
    Settle.normalize(Braid(sealedZone, openZone))

extension [K, A](a: Strand[K, A])

  // @what: the join of two Strands, with the sealed value fixed to Nothing.
  // @why: Scala never infers Nothing for a type parameter, so the general join leaves S open and finds two Merge instances.
  def join(that: Strand[K, A])(using Merge[A]): Strand[K, A] = Settle.extend[K, Nothing, A](a, that)

extension [K, S, O](a: Braid[K, S, O])

  // @what: the settled union. It reads `that` and the heights next to it, not the history of `a`.
  // @why: `a` is settled by construction, so only the keys of `that` can change a zone (geth's chain freezer).
  def join(that: Braid[K, S, O])(using Merge[S], Merge[O], Absorb[O, S]): Braid[K, S, O] =
    Settle.extend(a, that)

  // @what: the parents of the open roots above the sealed tip, and of the sealed roots above the lowest one.
  // @why: a level, not an event (Q10). A lost request comes back.
  // @why: below the sealed tip, a parent is sealed, lost, or in a sealed gap that the sealed side asks for.
  // @ref: @/docs/wip/2026-W42-braid-module-plan.md
  def gaps: Set[K] =
    val floor     = a.sealedZone.highestHeight
    val underOpen = a.openZone.roots
      .flatMap(a.openZone.node)
      .filter(n => floor.forall(n.height - 1 > _))
      .map(_.parent)
    val lowest      = a.sealedZone.lowestHeight.toSet.flatMap(a.sealedZone.atHeight)
    val underSealed = (a.sealedZone.roots -- lowest).flatMap(a.sealedZone.parent).filterNot(a.openZone.keys.contains)
    underOpen ++ underSealed

  // @what: the keys at height `t` or above, in both zones. A settled Braid stays settled.
  // @invariant: with `t` at or below the sealed tip, `cut(t)` commutes with `join` on the structure.
  // @why: a key below `t` can join again later, by the usual rules. The caller refuses it (Q11).
  // @ref: [[CutLawTest]]
  def cut(t: Long): Braid[K, S, O] =
    def below[A](z: Zone[K, A]): Set[K] = z.keys.filter(k => z.node(k).exists(_.height < t))
    Braid(a.sealedZone.retire(below(a.sealedZone)), a.openZone.retire(below(a.openZone)))

  // @what: the height of the top block of the lowest sealed segment, a run of sealed blocks with no missing parent.
  // @why: a cut above it would drop a hole between two segments, and `gaps` would stop asking for it.
  // @ref: @/docs/study/2026-W43-braid-finality-seal.md
  def keptHeight: Option[Long] =
    val z                                 = a.sealedZone
    @tailrec def top(k: K, h: Long): Long =
      z.atHeight(h + 1).find(c => z.parent(c).contains(k)) match
        case Some(child) => top(child, h + 1)
        case None        => h
    z.lowestHeight.flatMap(h => z.atHeight(h).headOption.map(top(_, h)))

  // @what: the freezer of step 6. It keeps the top block of the lowest sealed segment and every key above it.
  def freeze: Braid[K, S, O] = keptHeight.fold(a)(cut)
