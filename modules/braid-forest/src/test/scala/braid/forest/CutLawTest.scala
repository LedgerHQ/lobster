// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.*
import braid.forest.BraidGen.*
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop
import org.scalacheck.Prop.propBoolean
import org.scalacheck.Test

// @what: two random states and a cut height, as a depth under the sealed tip of their join.
final case class CutCase(merge: NamedMerge, x: Raw, y: Raw, depth: Long)

// @what: the cut and the freezer on the structure. The law of design point 3 of the step-7 study, on the real cut.
// @ref: [[Braid]]
class CutLawTest extends ScalaCheckSuite:

  override def scalaCheckTestParameters: Test.Parameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(50_000)

  private val cases: Gen[CutCase] =
    for
      u     <- universes
      m     <- Gen.oneOf(merges)
      x     <- raws(u, randomValue)
      y     <- raws(u, randomValue)
      depth <- Gen.choose(0L, 16L)
    yield CutCase(m, x, y, depth)

  // @what: the Braid settled again from its own zones. A settled Braid has the same structure.
  private def resettled(b: Braid[Block, Int, Int])(using Merge[Int]): Shape = shape(Braid.of(b.sealedZone, b.openZone))

  property("a cut at or below the sealed tip commutes with join, and asks for nothing under it"):
    Prop.forAllNoShrink(cases): c =>
      given Merge[Int] = c.merge.merge
      val x            = settled(c.x)
      val y            = settled(c.y)
      val xy           = x.join(y)
      xy.sealedZone.highestHeight.fold(Prop.passed): tip =>
        val t   = tip - c.depth
        val cut = xy.cut(t)
        Prop.all(
          (shape(cut) == shape(x.cut(t).join(y.cut(t)))) :| "commutes with join",
          (shape(cut) == resettled(cut)) :| "stays settled",
          cut.gaps.forall(_.height >= t) :| "no gap under the cut"
        )

  property("the freezer keeps the gaps, stays settled, and cuts at or below the sealed tip"):
    Prop.forAllNoShrink(cases): c =>
      given Merge[Int] = c.merge.merge
      val xy           = settled(c.x).join(settled(c.y))
      val frozen       = xy.freeze
      Prop.all(
        (frozen.gaps == xy.gaps) :| "the same gaps",
        (shape(frozen) == resettled(frozen)) :| "stays settled",
        (shape(frozen.freeze) == shape(frozen)) :| "idempotent",
        xy.keptHeight.forall(k => xy.sealedZone.highestHeight.exists(k <= _)) :| "at or below the sealed tip",
        (frozen.sealedZone.lowestHeight == xy.keptHeight) :| "the kept block is the lowest sealed block"
      )

  test("a cut above the sealed tip empties the sealed zone, and gaps asks under the cut"):
    given Merge[Int] = (a, _) => a
    val state        = Braid.of(
      Chain.of(Map(Block(2, 0) -> Node(Block(1, 0), 2L, 0))),
      Forest.one(Block(5, 0), Block(4, 0), 5L, 0).union(Forest.one(Block(6, 0), Block(5, 0), 6L, 0))
    )
    val cut = state.cut(6)
    assertEquals(cut.sealedZone.keys, Set.empty[Block])
    assertEquals(cut.gaps, Set(Block(5, 0)), "the parent of the lowest open block, under the cut")
