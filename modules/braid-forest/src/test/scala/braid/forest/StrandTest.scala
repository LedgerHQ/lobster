// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.*
import munit.FunSuite
import scala.util.Random

// @what: a Strand is a Braid with one zone. Its sealed zone holds Nothing, so a join never moves or drops a key.
class StrandTest extends FunSuite:

  private def b(h: Long, tag: String): B = B(h, tag)

  private def strand(links: (B, B)*): Strand[B, Unit] =
    Braid.of(
      Chain.empty[B],
      links.map((k, p) => Forest.one(k, p, k.height, ())).foldLeft(Forest.empty[B]: Zone[B, Unit])(_.union(_))
    )

  test("a join keeps every key, also two keys at one height, and never calls Absorb"):
    val a      = strand(b(1, "c") -> b(0, "c"), b(2, "c") -> b(1, "c"))
    val fork   = strand(b(2, "x") -> b(1, "c"), b(3, "x") -> b(2, "x"))
    val joined = a.join(fork)
    assertEquals(joined.sealedZone.keys, Set.empty[B])
    assertEquals(joined.openZone.keys, Set(b(1, "c"), b(2, "c"), b(2, "x"), b(3, "x")))
    assertEquals(joined.openZone.roots, Set(b(1, "c")))

  test("gaps asks for the parent of every root, as no sealed tip gives a floor"):
    val split = strand(b(5, "c") -> b(4, "c"), b(9, "c") -> b(8, "c"))
    assertEquals(split.gaps, Set(b(4, "c"), b(8, "c")))

  test("random strands: join is associative, commutative and idempotent"):
    val rnd   = Random(20261023L)
    val links =
      (1L to 12L).flatMap(h => Seq(b(h, "c") -> b(h - 1, "c"), b(h, "x") -> b(h - 1, if h % 3 == 0 then "c" else "x")))
    (1 to 500).foreach: round =>
      def pick      = strand(links.filter(_ => rnd.nextDouble() < 0.4)*)
      val (x, y, z) = (pick, pick, pick)
      assertEquals(x.join(y).join(z), x.join(y.join(z)), s"associative, round $round")
      assertEquals(x.join(y), y.join(x), s"commutative, round $round")
      assertEquals(x.join(y).join(y), x.join(y), s"idempotent, round $round")
      assertEquals(x.join(y).sealedZone.keys, Set.empty[B], s"nothing is sealed, round $round")
