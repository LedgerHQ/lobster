// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.*
import org.scalacheck.Gen

final case class Block(height: Long, branch: Int) derives CanEqual

// @what: the blocks that every node agrees on (Q1). The sealed zone of a node is a subset of `canonical`.
final case class Universe(canonical: Map[Block, Block], all: Map[Block, Block])

// @what: one input before the join that settles it. It holds the sealed blocks and the open blocks, with their values.
final case class Raw(sealedBlocks: Map[Block, Node[Block, Int]], openBlocks: Map[Block, Node[Block, Int]])

// @what: the merge of one case, by name so that a failure says which one.
final case class NamedMerge(name: String, merge: Merge[Int]):
  override def toString: String = name

// @what: the structure of a Braid with no value. It holds the nodes of each zone and the open roots.
final case class Shape(
    sealedNodes: Map[Block, Node[Block, Unit]],
    openNodes: Map[Block, Node[Block, Unit]],
    roots: Set[Block]
)

// @what: random Braids under the trust of Q1, for the law and view tests.
object BraidGen:

  val merges: Seq[NamedMerge] = Seq(
    NamedMerge("first", (a, _) => a),
    NamedMerge("last", (_, b) => b),
    NamedMerge("max", _ max _),
    NamedMerge("31a+b", (a, b) => 31 * a + b)
  )

  // @what: the value that every honest node reports for a block, as a fact about the block (Q8).
  def fact(k: Block): Int = (k.height * 7 + k.branch).toInt

  val randomValue: Block => Gen[Int] = _ => Gen.choose(-50, 50)

  val factValue: Block => Gen[Int] = k => Gen.const(fact(k))

  private def subset[T](ts: Seq[T], p: Double): Gen[Seq[T]] =
    Gen.listOfN(ts.size, Gen.prob(p)).map(flags => ts.zip(flags).collect { case (t, true) => t })

  val universes: Gen[Universe] =
    for
      top <- Gen.choose(6L, 15L)
      canonical = (0L to top).map(h => Block(h, 0) -> Block(h - 1, 0)).toMap
      forkCount <- Gen.choose(0, 4)
      forks     <- (1 to forkCount).foldLeft(Gen.const(Map.empty[Block, Block])): (acc, i) =>
        for
          done     <- acc
          fromFork <- Gen.prob(0.3)
          base     <-
            if fromFork && done.nonEmpty then Gen.oneOf(done.keys.toSeq) else Gen.choose(0L, top - 1).map(Block(_, 0))
          length <- Gen.choose(1, 3)
        yield done ++ (1 to length).map(d =>
          Block(base.height + d, i) -> (if d == 1 then base else Block(base.height + d - 1, i))
        )
    yield Universe(canonical, canonical ++ forks)

  private def nodes(links: Seq[(Block, Block)], value: Block => Gen[Int]): Gen[Map[Block, Node[Block, Int]]] =
    Gen
      .sequence[List[(Block, Node[Block, Int])], (Block, Node[Block, Int])](
        links.map((k, p) => value(k).map(v => k -> Node(p, k.height, v)))
      )
      .map(_.toMap)

  def raws(u: Universe, value: Block => Gen[Int]): Gen[Raw] =
    for
      sealedLinks <- subset(u.canonical.toSeq, 0.25)
      openLinks   <- subset(u.all.toSeq, 0.35)
      sealedNodes <- nodes(sealedLinks, value)
      openNodes   <- nodes(openLinks, value)
    yield Raw(sealedNodes, openNodes)

  // @what: the raw input as one Braid, not settled. A change that `add` takes can look like this.
  def raw(r: Raw)(using Merge[Int]): Braid[Block, Int, Int] =
    val openZone =
      r.openBlocks
        .map((k, n) => Forest.one(k, n.parent, n.height, n.value))
        .foldLeft(Forest.empty[Block]: Zone[Block, Int])(_.union(_))
    Braid(Chain.of(r.sealedBlocks), openZone)

  // @what: a state that a node can hold. It is the raw input, settled by a join with the empty Braid.
  def settled(r: Raw)(using Merge[Int]): Braid[Block, Int, Int] =
    val openZone =
      r.openBlocks
        .map((k, n) => Forest.one(k, n.parent, n.height, n.value))
        .foldLeft(Forest.empty[Block]: Zone[Block, Int])(_.union(_))
    Braid.of(Chain.of(r.sealedBlocks), openZone)

  // @what: the structure of a Braid, read through the traits.
  def shape[S, O](b: Braid[Block, S, O]): Shape =
    def strip[A](keys: Set[Block], node: Block => Option[Node[Block, A]]): Map[Block, Node[Block, Unit]] =
      keys.flatMap(k => node(k).map(n => k -> n.copy(value = ()))).toMap
    Shape(strip(b.sealedZone.keys, b.sealedZone.node), strip(b.openZone.keys, b.openZone.node), b.openZone.roots)
