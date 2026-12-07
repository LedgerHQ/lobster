// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

import munit.FunSuite

// @what: the freezer of step 6. The gate of the plan is the hole between two sealed segments.
class FreezeTest extends FunSuite:

  private def c(h: Long): B = B(h, "c")
  private def x(h: Long): B = B(h, "x")

  private def chain(from: Long, to: Long): Seq[(B, B)] = (from to to).map(h => c(h) -> c(h - 1))

  test("one sealed segment: the freezer keeps its top block only"):
    val state = TestBraid.sealedOnly(chain(97, 100)*).join(TestBraid.open(c(101) -> c(100)))
    assertEquals(state.keptHeight, Some(100L))
    val frozen = state.freeze
    assertEquals(frozen.sealedZone.keys, Set(c(100)))
    assertEquals(frozen.openZone.keys, Set(c(101)))
    assertEquals(frozen.gaps, Set.empty[B])

  test("with a hole between two sealed segments, the gap stays until the hole closes"):
    val start = TestBraid.sealedOnly(chain(97, 100) ++ chain(104, 106)*).freeze
    assertEquals(
      start.sealedZone.keys,
      Set(c(100), c(104), c(105), c(106)),
      "the cut keeps the top of the lowest segment"
    )
    assertEquals(start.gaps, Set(c(103)))
    val fill    = Seq(c(103) -> c(102), c(102) -> c(101))
    val partial = fill.foldLeft(start)((s, l) => s.join(TestBraid.open(l)).freeze)
    assertEquals(partial.keptHeight, Some(100L), "the cut does not move while the hole is open")
    assertEquals(
      partial.sealedZone.keys,
      Set(c(100), c(102), c(103), c(104), c(105), c(106)),
      "rule 1 seals each fetched parent"
    )
    assertEquals(partial.gaps, Set(c(101)))
    val closed = partial.join(TestBraid.open(c(101) -> c(100))).freeze
    assertEquals(closed.keptHeight, Some(106L))
    assertEquals(closed.sealedZone.keys, Set(c(106)))
    assertEquals(closed.gaps, Set.empty[B])

  test("a cut drops the keys below its height in both zones and keeps the others"):
    val state = Braid(TestSealed.of(chain(99, 101)*), TestOpen.of(x(98) -> x(97), c(102) -> c(101)))
    val cut   = state.cut(100)
    assertEquals(cut.sealedZone.keys, Set(c(100), c(101)))
    assertEquals(cut.openZone.keys, Set(c(102)))

  test("an empty sealed zone has no kept block, and the freezer changes nothing"):
    val state = TestBraid.open(c(5) -> c(4))
    assertEquals(state.keptHeight, None)
    assertEquals(state.freeze, state)
