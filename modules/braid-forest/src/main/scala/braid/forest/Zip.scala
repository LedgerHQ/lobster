// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.Absorb
import braid.Braid
import braid.Node

// @what: the inner zip of Braids, as a view of their outer zip. Or the symbolic Braid that holds every key, its neutral element.
// @why: an eager zip drops the one-sided blocks, and they can carry the seal of a shared key. The grouping then changes the zones.
// @why: so `Aligned` keeps every block of the outer zip, with `Some` on a key that every side holds. `view` drops the rest at the end.
// @ref: [[ZipLawsTest]]
enum Zip[K, +S, +O]:
  case Aligned[K, S, O](carrier: Braid[K, Option[S], Option[O]]) extends Zip[K, S, O]
  case Everywhere[K, S, O](sealedValue: S, openValue: O)         extends Zip[K, S, O]

object Zip:

  def of[K, S, O](b: Braid[K, S, O]): Zip[K, S, O] = Aligned(b.bimap(Some(_), Some(_)))

  // @what: a key that moves to the sealed zone keeps its absence, or converts its value.
  private[forest] def absent[O, S](using a: Absorb[O, S]): Absorb[Option[O], Option[S]] = _.map(a.toSealed)

  private[forest] def pair[A, B](t: These[Option[A], Option[B]]): Option[(A, B)] = t match
    case These.Both(Some(a), Some(b)) => Some((a, b))
    case _                            => None

extension [K, S1, O1](z: Zip[K, S1, O1])

  // @what: the inner zip. `Everywhere` pairs its value with every key of the other side, in the zone of that key.
  // @why: an extension, not a member. `Absorb` is invariant in S, so a member would break the covariance of S.
  def zip[S2, O2](that: Zip[K, S2, O2])(using Absorb[O1, S1], Absorb[O2, S2]): Zip[K, (S1, S2), (O1, O2)] =
    (z, that) match
      case (Zip.Everywhere(s1, o1), Zip.Everywhere(s2, o2)) => Zip.Everywhere((s1, s2), (o1, o2))
      case (Zip.Everywhere(s1, o1), Zip.Aligned(b))         => Zip.Aligned(b.bimap(_.map((s1, _)), _.map((o1, _))))
      case (Zip.Aligned(a), Zip.Everywhere(s2, o2))         => Zip.Aligned(a.bimap(_.map((_, s2)), _.map((_, o2))))
      // @why: the match binds a subtype of S1 and O1. The ascription widens it back, so the givens of S1 and O1 apply.
      case (Zip.Aligned(a), Zip.Aligned(b)) =>
        val l: Braid[K, Option[S1], Option[O1]] = a
        val r: Braid[K, Option[S2], Option[O2]] = b
        Zip.Aligned(l.align(r)(using Zip.absent[O1, S1], Zip.absent[O2, S2]).bimap(Zip.pair, Zip.pair))

  // @what: the keys that every side holds, with their values. None for `Everywhere`, which holds every key.
  // @invariant: the view is settled. Dropping a key never adds an open parent to a sealed block, nor an open block at a sealed height.
  def view: Option[Braid[K, S1, O1]] = z match
    case Zip.Everywhere(_, _) => None
    case Zip.Aligned(c)       =>
      def kept[A](nodes: Map[K, Node[K, Option[A]]]): Map[K, Node[K, A]] =
        nodes.collect { case (k, n @ Node(_, _, Some(v))) => k -> n.copy(value = v) }
      val open = kept(Forest.from(c.openZone).nodes)
      Some(
        Braid(
          Chain.of(kept(Chain.from(c.sealedZone).nodes)),
          Forest(open, Nodes.rootsOf(open, open.keys), Nodes.heights(open))
        )
      )
