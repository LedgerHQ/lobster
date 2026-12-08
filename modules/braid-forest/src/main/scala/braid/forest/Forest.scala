// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.Merge
import braid.Node
import braid.Zone
import scala.annotation.tailrec
import scala.collection.immutable.TreeMap

// @what: a zone with any number of keys per height. The open zone of a Braid uses it.
// @invariant: `roots` holds exactly the keys whose parent is not in the forest.
// @invariant: `byHeight` holds exactly the keys, with no empty set. It is ordered, so the lowest and highest heights cost O(log n).
final case class Forest[K, +A](nodes: Map[K, Node[K, A]], roots: Set[K], byHeight: TreeMap[Long, Set[K]])
    extends Zone[K, A]:

  def keys: Set[K]                   = nodes.keySet
  def node(k: K): Option[Node[K, A]] = nodes.get(k)
  def parent(k: K): Option[K]        = nodes.get(k).map(_.parent)
  def atHeight(h: Long): Set[K]      = byHeight.getOrElse(h, Set.empty)
  def lowestHeight: Option[Long]     = byHeight.headOption.map(_._1)
  def highestHeight: Option[Long]    = byHeight.lastOption.map(_._1)

  def only(ks: Set[K]): Forest[K, A] =
    val kept = Nodes.read(ks, nodes.get)
    Forest(kept, Nodes.rootsOf(kept, kept.keys), Nodes.heights(kept))

  def retire(ks: Set[K]): Forest[K, A] =
    val gone = Nodes.read(ks, nodes.get)
    if gone.isEmpty then this
    else
      val kept = nodes -- gone.keys
      // @why: a child of a removed key becomes a root. It sits one height above, so the height index finds it.
      // @why: each child height is read once, so N forks removed at one height cost one read of the next height.
      val orphans = gone.values
        .map(_.height + 1)
        .toSet
        .flatMap(h => atHeight(h).filter(c => kept.get(c).exists(n => gone.contains(n.parent))))
      Forest(kept, (roots -- gone.keys) ++ orphans, Nodes.withoutHeights(byHeight, gone))

  // @invariant: keeps every key, every parent link and the roots. Only the values change.
  def mapValues[B](f: A => B): Forest[K, B] = copy(nodes = nodes.map((k, n) => k -> n.copy(value = f(n.value))))

  // @why: every step reads `that` and the roots, never all the nodes of `this`, so a small change costs little.
  def absorb[B >: A, C](that: Zone[K, C])(f: C => B)(using Merge[B]): Forest[K, B] =
    val other = Forest.from(that).mapValues(f)
    val all   = Nodes.union[K, B](nodes, other.nodes)
    // @why: a root of the union is a root on each side that holds it, so only the old roots are candidates.
    Forest(all, Nodes.rootsOf(all, roots ++ other.roots), Nodes.withHeights(byHeight, other.nodes))

// @what: the first key under a zone that the zone does not hold, with its height.
final case class Anchor[K](key: K, height: Long)

object Forest:

  def empty[K]: Forest[K, Nothing] = Forest(Map.empty, Set.empty, TreeMap.empty)

  // @what: the tips of a zone. A key of the zone that is the parent of no key of the zone.
  // @why: read through the trait, not stored on `Zone`. O(n) on about 100 open keys, and no index to keep in step.
  def leaves[K](z: Zone[K, ?]): Set[K] = z.keys -- z.keys.flatMap(z.parent)

  // @what: walks down parent links from `k` until parent not in zone. None when `k` is absent or ancestry cycles.
  // @invariant: revisiting a parent proves cyclic ancestry, so anchor returns None instead of recursing forever.
  // @invariant: an isolated key anchors on its own parent, at its height minus one.
  def anchor[K](z: Zone[K, ?], k: K): Option[Anchor[K]] =
    @tailrec
    def down(n: Node[K, ?], visited: Set[K]): Option[Anchor[K]] =
      if visited.contains(n.parent) then None
      else
        z.node(n.parent) match
          case Some(p) => down(p, visited + n.parent)
          case None    => Some(Anchor(n.parent, n.height - 1))
    z.node(k).flatMap(n => down(n, Set(k)))

  def one[K, A](key: K, parent: K, height: Long, value: A): Forest[K, A] =
    val nodes = Map(key -> Node(parent, height, value))
    Forest(nodes, Nodes.rootsOf(nodes, nodes.keys), Nodes.heights(nodes))

  // @what: the same zone as a Forest. Another class is read through the trait, in O(n).
  def from[K, A](z: Zone[K, A]): Forest[K, A] = z match
    case f: Forest[K, A] => f
    case _               =>
      val nodes = Nodes.read(z.keys, z.node)
      Forest(nodes, Nodes.rootsOf(nodes, nodes.keys), Nodes.heights(nodes))
