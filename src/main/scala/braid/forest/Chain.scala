// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.Merge
import braid.Node
import braid.Zone
import scala.collection.immutable.TreeMap

// @what: a zone with one key per height, indexed by height (a TreeMap, so also below zero) and by key.
// @invariant: `byHeight` and `nodes` hold the same keys. `roots` holds the keys whose parent is not in the chain.
// @invariant: a second key at one height fails loudly, as `byHeight` would hide it from `atHeight`.
final case class Chain[K, +A](byHeight: TreeMap[Long, K], nodes: Map[K, Node[K, A]], roots: Set[K]) extends Zone[K, A]:

  def keys: Set[K]                   = nodes.keySet
  def node(k: K): Option[Node[K, A]] = nodes.get(k)
  def parent(k: K): Option[K]        = nodes.get(k).map(_.parent)
  def atHeight(h: Long): Set[K]      = byHeight.get(h).toSet
  def lowestHeight: Option[Long]     = byHeight.headOption.map(_._1)
  def highestHeight: Option[Long]    = byHeight.lastOption.map(_._1)

  // @why: O(n), as a join never retires or selects sealed keys. Only a test or a view does.
  def only(ks: Set[K]): Chain[K, A]   = Chain.of(nodes.filter((k, _) => ks.contains(k)))
  def retire(ks: Set[K]): Chain[K, A] = Chain.of(nodes.filter((k, _) => !ks.contains(k)))

  // @invariant: keeps every key, every parent link and the roots. Only the values change.
  def mapValues[B](f: A => B): Chain[K, B] = copy(nodes = nodes.map((k, n) => k -> n.copy(value = f(n.value))))

  // @why: under the trust of Q1, two sealed zones never hold two keys at one height. A break fails here, not later.
  def absorb[B >: A, C](that: Zone[K, C])(f: C => B)(using Merge[B]): Chain[K, B] =
    val other = Chain.from(that).mapValues(f)
    other.byHeight.collectFirst { case (h, k) if byHeight.get(h).exists(_ != k) => h }.foreach(Chain.twoKeysAt)
    val all = Nodes.union[K, B](nodes, other.nodes)
    Chain(byHeight ++ other.byHeight, all, Nodes.rootsOf(all, roots ++ other.roots))

object Chain:

  def empty[K]: Chain[K, Nothing] = Chain(TreeMap.empty, Map.empty, Set.empty)

  def of[K, A](nodes: Map[K, Node[K, A]]): Chain[K, A] =
    nodes.groupBy(_._2.height).collectFirst { case (h, ks) if ks.size > 1 => h }.foreach(twoKeysAt)
    Chain(TreeMap.from(nodes.map((k, n) => n.height -> k)), nodes, Nodes.rootsOf(nodes, nodes.keys))

  private def twoKeysAt(h: Long): Nothing = throw IllegalArgumentException(
    s"a Chain holds one key per height, and height $h has two"
  )

  // @what: the same zone as a Chain. Another class is read through the trait, in O(n).
  def from[K, A](z: Zone[K, A]): Chain[K, A] = z match
    case c: Chain[K, A] => c
    case _              => of(Nodes.read(z.keys, z.node))
