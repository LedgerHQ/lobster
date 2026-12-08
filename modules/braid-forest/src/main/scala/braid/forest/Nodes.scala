// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.Merge
import braid.Node
import scala.collection.immutable.TreeMap

private[forest] object Nodes:

  // @what: the union of two node maps. A shared key keeps the parent and the height of `a`, and merges the two values.
  // @why: under the trust of Q1, a hash fixes its parent and its height, so only the values can differ.
  def union[K, A](a: Map[K, Node[K, A]], b: Map[K, Node[K, A]])(using m: Merge[A]): Map[K, Node[K, A]] =
    b.foldLeft(a): (acc, kv) =>
      acc.updatedWith(kv._1)(old => Some(old.fold(kv._2)(n => n.copy(value = m.merge(n.value, kv._2.value)))))

  // @what: the candidates whose parent is not in `nodes`.
  // @invariant: every key of `candidates` is in `nodes`.
  def rootsOf[K, A](nodes: Map[K, Node[K, A]], candidates: Iterable[K]): Set[K] =
    candidates.iterator.filter(k => !nodes.contains(nodes(k).parent)).toSet

  // @what: the nodes of the given keys, read through `node`.
  def read[K, A](keys: Set[K], node: K => Option[Node[K, A]]): Map[K, Node[K, A]] =
    keys.iterator.flatMap(k => node(k).map(k -> _)).toMap

  // @what: the keys by height.
  def heights[K, A](nodes: Map[K, Node[K, A]]): TreeMap[Long, Set[K]] =
    withHeights(TreeMap.empty, nodes)

  def withHeights[K, A](index: TreeMap[Long, Set[K]], nodes: Map[K, Node[K, A]]): TreeMap[Long, Set[K]] =
    nodes.foldLeft(index)((acc, kv) => acc.updated(kv._2.height, acc.getOrElse(kv._2.height, Set.empty) + kv._1))

  // @invariant: drops a height that becomes empty, so two equal forests have equal indexes.
  def withoutHeights[K, A](index: TreeMap[Long, Set[K]], nodes: Map[K, Node[K, A]]): TreeMap[Long, Set[K]] =
    nodes.foldLeft(index): (acc, kv) =>
      acc.updatedWith(kv._2.height)(_.map(_ - kv._1).filter(_.nonEmpty))
