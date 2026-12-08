// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.*
import braid.forest.BraidGen.shape
import munit.FunSuite

// @what: a sealed value of another type than the open value, so that `Absorb` is a real conversion.
final case class Attested(reporters: Set[String])

// @what: `Absorb` and `Merge` values after the 6 join orders of three Chain/Forest Braids, with S other than O.
// @why: the join laws hold on the structure for any merge. The values agree only if the merges commute and `toSealed` maps one onto the other.
// @ref: @/docs/study/2026-W45-braid-fresnel-step7/README.md item A2
class AbsorbValueTest extends FunSuite:

  private type Reporters = Set[String]

  private given Merge[Reporters] = _ union _

  private def c(h: Long): Block = Block(h, 0)
  private val fork: Block       = Block(2, 1)

  private def parentOf(k: Block): Block = if k == fork then c(1) else c(k.height - 1)

  private def open(reporter: String, keys: Block*): Zone[Block, Reporters] =
    keys
      .map(k => Forest.one(k, parentOf(k), k.height, Set(reporter)))
      .foldLeft(Forest.empty[Block]: Zone[Block, Reporters])(_.union(_))

  // @what: a and b see the open chain and the fork at height 2. c seals height 3, so the join seals 1 to 3 and loses the fork.
  private def braids[S](tip: S)(using Merge[S], Absorb[Reporters, S]): Map[String, Braid[Block, S, Reporters]] = Map(
    "a" -> Braid.of[Block, S, Reporters](Chain.empty[Block], open("a", c(1), c(2), c(3), c(4), fork)),
    "b" -> Braid.of[Block, S, Reporters](Chain.empty[Block], open("b", c(2), c(3), c(4), fork)),
    "c" -> Braid.of[Block, S, Reporters](Chain.of(Map(c(3) -> Node(c(2), 3L, tip))), open("c", c(4)))
  )

  // @what: each arrival order of the three Braids, named by the order.
  private def joins[S](tip: S)(using Merge[S], Absorb[Reporters, S]): Map[String, Braid[Block, S, Reporters]] =
    val bs = braids(tip)
    bs.keys.toList.permutations.map(p => p.mkString(" then ") -> p.map(bs).reduceLeft(_.join(_))).toMap

  private def values[A](z: Zone[Block, A]): Map[Block, A] = z.keys.flatMap(k => z.node(k).map(n => k -> n.value)).toMap

  test("a commutative, idempotent merge and a homomorphic toSealed give the same values in every order"):
    given Merge[Attested]             = (x, y) => Attested(x.reporters union y.reporters)
    given Absorb[Reporters, Attested] = Attested(_)
    val all                           = joins(Attested(Set("c")))
    assertEquals(all.size, 6)
    val expectedSealed =
      Map(c(1) -> Attested(Set("a")), c(2) -> Attested(Set("a", "b")), c(3) -> Attested(Set("a", "b", "c")))
    all.foreach: (order, b) =>
      assertEquals(shape(b), shape(all("a then b then c")), order)
      assertEquals(values(b.sealedZone), expectedSealed, order)
      assertEquals(values(b.openZone), Map(c(4) -> Set("a", "b", "c")), order)
      assert(b.sealedZone.isInstanceOf[Chain[?, ?]] && b.openZone.isInstanceOf[Forest[?, ?]], order)

  test("a non-commutative merge and a toSealed of size give values that depend on the order, on one structure"):
    given Merge[Int]             = (x, y) => 10 * x + y
    given Absorb[Reporters, Int] = _.size
    val all                      = joins(0)
    assertEquals(all.size, 6)
    all.foreach: (order, b) =>
      assertEquals(shape(b), shape(all("a then b then c")), order)
      assertEquals(values(b.openZone), Map(c(4) -> Set("a", "b", "c")), order)
    assertEquals(values(all("a then b then c").sealedZone)(c(2)), 2)
    assertEquals(values(all("a then c then b").sealedZone)(c(2)), 11)
    assert(all.values.map(b => values(b.sealedZone)).toSet.size > 1)
