// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

import munit.FunSuite

class GapsTest extends FunSuite:

  private def c(h: Long): B = B(h, "c")
  private def x(h: Long): B = B(h, "x")

  test("a gap in the sealed zone asks for the missing block, the lowest sealed block asks for nothing"):
    val state = TestBraid.sealedOnly(c(100) -> c(99), c(102) -> c(101), c(99) -> c(98))
    assertEquals(state.gaps, Set(c(101)))

  test("an open root asks for its parent, a root on the sealed chain does not"):
    val state = TestBraid.sealedOnly(c(100) -> c(99)).join(TestBraid.open(c(101) -> c(100), c(104) -> c(103)))
    assertEquals(state.gaps, Set(c(103)))

  test("a sealed gap that the open zone holds is not asked"):
    val state = Braid.of(TestSealed.of(c(99) -> c(98), c(102) -> c(101)), TestOpen.of(c(101) -> c(100)))
    assertEquals(state.gaps, Set(c(100)))

  test("a gap closes when the missing block arrives"):
    val before = TestBraid.open(c(103) -> c(102), c(101) -> c(100))
    assertEquals(before.gaps, Set(c(100), c(102)))
    val after = before.join(TestBraid.open(c(102) -> c(101)))
    assertEquals(after.gaps, Set(c(100)))

  test("a lost fork and its child ask for nothing"):
    val state =
      TestBraid.sealedOnly(c(100) -> c(99), c(101) -> c(100)).join(TestBraid.open(x(101) -> c(100), x(102) -> x(101)))
    assertEquals(state.openZone.keys, Set(x(102)), "x101 is lost, x102 waits for its height")
    assertEquals(state.gaps, Set.empty[B], "x101 sits at the sealed tip, so nobody asks for it")

  test("an empty Braid asks for nothing"):
    assertEquals(Braid(TestSealed.empty, TestOpen.empty).gaps, Set.empty[B])
