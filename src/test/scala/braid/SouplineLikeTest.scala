// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

import scala.collection.immutable.TreeMap

// @what: the key of soupline, as `Block(number, hash)`.
final case class Blk(number: Long, hash: String) derives CanEqual

// @what: an open block as soupline keeps it, with the transaction counts that the nodes reported.
final case class OpenNode(parent: Blk, txCounts: Set[Int]) derives CanEqual

// @what: one sealed row with a compact value. The reported counts of the open block become one count.
final case class SealedRow(block: Blk, parent: Blk, txCount: Int) derives CanEqual

// @what: the soupline-like open zone, keyed by block.
final case class OpenBlocks(nodes: Map[Blk, OpenNode]) extends Zone[Blk, Set[Int]] derives CanEqual:
  def keys: Set[Blk]                            = nodes.keySet
  def node(k: Blk): Option[Node[Blk, Set[Int]]] = nodes.get(k).map(n => Node(n.parent, k.number, n.txCounts))
  def parent(k: Blk): Option[Blk]               = nodes.get(k).map(_.parent)
  def roots: Set[Blk]                           = nodes.keySet.filter(k => !nodes.contains(nodes(k).parent))
  def atHeight(h: Long): Set[Blk]               = nodes.keySet.filter(_.number == h)
  def lowestHeight: Option[Long]                = nodes.keySet.map(_.number).minOption
  def highestHeight: Option[Long]               = nodes.keySet.map(_.number).maxOption
  def only(ks: Set[Blk]): OpenBlocks            = OpenBlocks(nodes.filter((k, _) => ks.contains(k)))
  def retire(ks: Set[Blk]): OpenBlocks          = copy(nodes = nodes -- ks)

  // @why: a join of two open zones maps with the identity, so this test zone reads the other side as it is.
  def absorb[O2 >: Set[Int], C](that: Zone[Blk, C])(f: C => O2)(using m: Merge[O2]): Zone[Blk, O2] =
    that match
      case other: OpenBlocks =>
        val ks = nodes.keySet ++ other.nodes.keySet
        OpenBlocks(ks.map(k => k -> OpenBlocks.merge(nodes.get(k), other.nodes.get(k))).toMap)
      case _ => throw IllegalArgumentException("this test zone joins only with itself")

// @what: the soupline-like sealed zone, indexed by height as `below: LongMap` in Braid P.
final case class SealedChain(byHeight: TreeMap[Long, SealedRow]) extends Zone[Blk, Int] derives CanEqual:
  lazy val index: Map[Blk, SealedRow] = byHeight.values.map(r => r.block -> r).toMap

  def keys: Set[Blk]                       = index.keySet
  def node(k: Blk): Option[Node[Blk, Int]] = index.get(k).map(r => Node(r.parent, k.number, r.txCount))
  def parent(k: Blk): Option[Blk]          = index.get(k).map(_.parent)
  def roots: Set[Blk]                      = index.keySet.filter(k => !index.contains(index(k).parent))
  def lowestHeight: Option[Long]           = byHeight.headOption.map(_._1)
  def highestHeight: Option[Long]          = byHeight.lastOption.map(_._1)
  def atHeight(h: Long): Set[Blk]          = byHeight.get(h).map(_.block).toSet
  def only(ks: Set[Blk]): SealedChain      = SealedChain(byHeight.filter((_, r) => ks.contains(r.block)))
  def retire(ks: Set[Blk]): SealedChain    = SealedChain(byHeight.filter((_, r) => !ks.contains(r.block)))

  // @why: the max keeps the move a union homomorphism. Two counts for one block merge the same way in both zones.
  def absorb[S2 >: Int, C](that: Zone[Blk, C])(f: C => S2)(using Merge[S2]): Zone[Blk, S2] =
    SealedChain.merge(
      byHeight,
      that.keys.flatMap(k => that.node(k).map(n => SealedRow(k, n.parent, SealedChain.count(f(n.value)))))
    )

object OpenBlocks:
  val empty: OpenBlocks = OpenBlocks(Map.empty)

  private def merge(a: Option[OpenNode], b: Option[OpenNode]): OpenNode =
    (a, b) match
      case (Some(x), Some(y)) => OpenNode(x.parent, x.txCounts ++ y.txCounts)
      case (Some(x), None)    => x
      case (None, Some(y))    => y
      case (None, None)       => throw IllegalStateException("a key of the union is in one side")

object SealedChain:
  val empty: SealedChain = SealedChain(TreeMap.empty)

  // @what: this test zone holds counts only. A wider value cannot reach it, as both zones of the suite are fixed.
  private def count(v: Any): Int = v match
    case i: Int => i
    case other  => throw IllegalArgumentException(s"this test zone holds counts, not $other")

  // @why: the max of two counts for one block, so the order of the inputs does not show.
  private def merge(rows: TreeMap[Long, SealedRow], more: Iterable[SealedRow]): SealedChain =
    SealedChain(more.foldLeft(rows): (acc, row) =>
      acc.updatedWith(row.block.number)(old =>
        Some(old.fold(row)(o => if o.block == row.block then o.copy(txCount = o.txCount.max(row.txCount)) else o))
      ))

object SouplineLikeTest:
  given Merge[Set[Int]]       = _ union _
  given Merge[Int]            = _ max _
  given Absorb[Set[Int], Int] = _.maxOption.getOrElse(0)

import SouplineLikeTest.given

// @what: the scenarios on soupline-like zones. The open zone holds the reported counts, the sealed zone one count.
// @why: the zones are not the shared Forest and Chain, so this test also shows that a caller can bring its own storage.
class SouplineLikeTest extends ScenarioSuite[Blk, Int, Set[Int]]:

  def key(w: W): Blk = Blk(w.height, s"${w.branch}${w.height}")

  // @what: the count that every honest node reports for a block.
  private def txCount(w: W): Int = (w.height % 7).toInt + w.branch.length

  private def openWith(link: Link, counts: Set[Int]): Braid[Blk, Int, Set[Int]] =
    Braid(SealedChain.empty, OpenBlocks(Map(key(link.child) -> OpenNode(key(link.parent), counts))))

  def seen(links: Link*): Braid[Blk, Int, Set[Int]] =
    Braid(
      SealedChain.empty,
      links
        .map(l => openWith(l, Set(txCount(l.child))).openZone)
        .foldLeft[Zone[Blk, Set[Int]]](OpenBlocks.empty)(_.union(_))
    )

  def finalChain(links: Link*): Braid[Blk, Int, Set[Int]] =
    Braid(
      SealedChain(
        TreeMap.from(links.map(l => l.child.height -> SealedRow(key(l.child), key(l.parent), txCount(l.child))))
      ),
      OpenBlocks.empty
    )

  test("the open value takes its compact form when the block is sealed"):
    val result = openWith(Link(c(101), c(100)), Set(12)).join(finalChain(Link(c(102), c(101)), Link(c(100), c(99))))
    assertEquals(result.sealedZone.node(key(c(101))).map(_.value), Some(12))
    assertEquals(result.openZone, OpenBlocks(Map.empty), "a sealed block leaves no trace in the open zone")

  test("two nodes that disagree on the value give one sealed value in any order"):
    val nodeA  = openWith(Link(c(101), c(100)), Set(12))
    val nodeB  = openWith(Link(c(101), c(100)), Set(13))
    val source = finalChain(Link(c(102), c(101)), Link(c(100), c(99)))
    val result = assertOrderFree(nodeA, nodeB, source)
    assertEquals(result.sealedZone.node(key(c(101))).map(_.value), Some(13))
