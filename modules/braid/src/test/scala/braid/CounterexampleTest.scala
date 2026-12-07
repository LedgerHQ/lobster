// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

import munit.FunSuite

// @what: the two smallest counterexamples of Q4, and the two fork rules of PR 1, as named tests.
// @ref: @/docs/study/2026-W42-braid-open-questions.md
// @ref: @/docs/wip/2026-W42-braid-module-plan.md
class CounterexampleTest extends FunSuite:

  private def c(h: Long): B = B(h, "c")
  private def x(h: Long): B = B(h, "x")

  // @what: every grouping and every order of three Braids gives one result.
  private def assertAllGroupings(a: TestBraid, b: TestBraid, d: TestBraid)(using munit.Location): TestBraid =
    val results = List(a, b, d).permutations.toList.flatMap:
      case List(p, q, r) => List(p.join(q).join(r), p.join(q.join(r)))
      case _             => Nil
    results.foreach(res => assertEquals(res, results.head))
    assertEquals(results.head.join(results.head), results.head, "idempotent")
    results.head

  test("walk from each sealed block, not from the top only"):
    val settles4c = Braid.of(TestSealed.of(c(4) -> c(3)), TestOpen.of(c(3) -> c(2)))
    val fork4x    = TestBraid.open(x(4) -> c(3))
    val settles6c = TestBraid.sealedOnly(c(6) -> c(5))
    val result    = assertAllGroupings(settles4c, fork4x, settles6c)
    assertEquals(result.sealedZone.keys, Set(c(3), c(4), c(6)))
    assertEquals(result.openZone.keys, Set.empty[B])

  test("a child of a lost block waits for its own height, in any order, and asks for nothing"):
    val settles3c = Braid.of(TestSealed.of(c(2) -> c(1), c(3) -> c(2)), TestOpen.of(x(3) -> c(2)))
    val holds4x   = TestBraid.open(x(4) -> x(3))
    val holds5x   = TestBraid.open(x(5) -> x(4))
    val result    = assertAllGroupings(settles3c, holds4x, holds5x)
    assertEquals(
      result.openZone.keys,
      Set(x(4), x(5)),
      "x3 is lost at the sealed height 3, heights 4 and 5 are not sealed"
    )
    assertEquals(result.gaps, Set.empty[B], "the parent x3 sits at the sealed tip, so nobody asks for it")

  test("a branch under a lost block stays open until its height is sealed, in any order"):
    val a      = B(101, "a")
    val b101   = B(101, "b")
    val b102   = B(102, "b")
    val base   = TestBraid.sealedOnly(a -> c(100), c(100) -> c(99))
    val j101   = TestBraid.open(b101 -> c(100))
    val j102   = TestBraid.open(b102 -> b101)
    val result = assertAllGroupings(base, j101, j102)
    assertEquals(result.openZone.keys, Set(b102), "b101 is lost at the sealed height 101, height 102 is not sealed")
    assertEquals(result.gaps, Set.empty[B])
    assertEquals(
      result.join(TestBraid.sealedOnly(B(102, "a") -> a)).openZone.keys,
      Set.empty[B],
      "height 102 sealed: b102 goes"
    )

  test("the child of the sealed tip stays open"):
    val result = TestBraid.sealedOnly(c(100) -> c(99)).join(TestBraid.open(c(101) -> c(100)))
    assertEquals(result.openZone.keys, Set(c(101)))
    assertEquals(result.sealedZone.keys, Set(c(100)))

  test("a sealed source settles the open blocks under it"):
    val open   = TestBraid.open(c(100) -> c(99), c(101) -> c(100), x(101) -> c(100), c(102) -> c(101))
    val result = open.join(TestBraid.sealedOnly(c(101) -> c(100)))
    assertEquals(result.sealedZone.keys, Set(c(100), c(101)))
    assertEquals(result.openZone.keys, Set(c(102)))

  test("an open block under a gap of the sealed zone stays open"):
    val gapped = TestBraid.sealedOnly(c(99) -> c(98), c(102) -> c(101))
    val result = gapped.join(TestBraid.open(c(100) -> c(99)))
    assertEquals(result.openZone.keys, Set(c(100)))
    val filled = result.join(TestBraid.open(c(101) -> c(100)))
    assertEquals(filled.sealedZone.keys, Set(c(99), c(100), c(101), c(102)))
    assertEquals(filled.openZone.keys, Set.empty[B])

  test("a self link does not loop"):
    val result = TestBraid.sealedOnly(c(100) -> c(99)).join(TestBraid.open(x(7) -> x(7)))
    assertEquals(result.openZone.keys, Set(x(7)))

  test("a long chain under a lost block stays open, asks for nothing, and costs no walk"):
    val depth  = 20_000L
    val chain  = (2L to depth).map(h => x(h) -> (if h == 2 then c(1) else x(h - 1)))
    val result = TestBraid.sealedOnly(c(1) -> c(0), c(2) -> c(1)).join(TestBraid.open(chain*))
    assertEquals(result.openZone.keys.size, (depth - 2).toInt, "x2 is lost at the sealed height 2, the rest waits")
    assertEquals(result.gaps, Set.empty[B])

  test("only and retire split a zone, and retire leaves no trace"):
    val zone = TestBraid
      .sealedOnly(c(2) -> c(1), c(3) -> c(2))
      .join(TestBraid.open(x(3) -> c(2), c(4) -> c(3), c(5) -> c(4)))
      .openZone
    val ks = Set(c(4), x(9))
    assertEquals(zone.only(ks), TestOpen(Set(c(4)), Map(c(4) -> c(3))))
    assertEquals(zone.retire(ks).keys, Set(c(5)))
    assertEquals(zone.only(ks).union(zone.retire(ks)), zone)

  test("a block that is not one height above its parent fails loudly, in both orders"):
    val parentFirst =
      intercept[IllegalArgumentException](TestBraid.open(c(3) -> c(2)).join(TestBraid.open(c(5) -> c(3))))
    assert(parentFirst.getMessage.contains("height 5 has its parent at height 3"), parentFirst.getMessage)
    val childFirst =
      intercept[IllegalArgumentException](TestBraid.open(c(5) -> c(3)).join(TestBraid.open(c(3) -> c(2))))
    assert(childFirst.getMessage.contains("height 5 has its parent at height 3"), childFirst.getMessage)
    val underSealed =
      intercept[IllegalArgumentException](TestBraid.sealedOnly(c(5) -> c(3)).join(TestBraid.sealedOnly(c(3) -> c(2))))
    assert(underSealed.getMessage.contains("height 5 has its parent at height 3"), underSealed.getMessage)

  test("the one-key-per-height check sees two sealed keys at one height"):
    val two = TestBraid.sealedOnly(c(101) -> c(100), x(101) -> c(100))
    assertEquals(sharedSealedHeights(two), Map(101L -> Set(c(101), x(101))))
