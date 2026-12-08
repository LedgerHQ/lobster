// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.*
import munit.FunSuite

// @what: the shape of the follow loop. One header at a time on top of one sealed root, with nothing sealed after it.
// @why: a join that re-reads every open block makes this case quadratic. `join` must stay linear.
class SequentialHeadersTest extends FunSuite:

  private val root: Braid[Long, Unit, Unit] = Braid(Chain.of(Map(0L -> Node(0L, 0L, ()))), Forest.empty[Long])

  private def header(h: Long): Braid[Long, Unit, Unit] = Braid(Chain.empty[Long], Forest.one(h, h - 1, h, ()))

  test("50 000 sequential headers through join, inside the default test timeout"):
    val end = (1L to 50_000L).foldLeft(root)((b, h) => b.join(header(h)))
    assertEquals(end.openZone.keys.size, 50_000)
    assertEquals(end.gaps, Set.empty[Long])

  test("a seal after a long open chain moves the chain and drops the fork above it"):
    val chain   = (1L to 2_000L).foldLeft(root)((b, h) => b.join(header(h)))
    val fork    = chain.join(Braid(Chain.empty[Long], Forest.one(-1001L, 1_000L, 1_001L, ())))
    val settled = fork.join(Braid(Chain.of(Map(1_500L -> Node(1_499L, 1_500L, ()))), Forest.empty[Long]))
    assertEquals(settled.sealedZone.keys, (0L to 1_500L).toSet)
    assertEquals(settled.openZone.keys, (1_501L to 2_000L).toSet)
    assertEquals(
      settled,
      fork.unionSettled(Braid(Chain.of(Map(1_500L -> Node(1_499L, 1_500L, ()))), Forest.empty[Long]))
    )

  test("a wide fork at one height leaves when that height is sealed, and its children when theirs is"):
    val forks = (1L to 1_000L).map(i => Forest.one(-i, 1L, 2L, ())) ++ (1L to 1_000L).map(i =>
      Forest.one(-1_000_000L - i, -i, 3L, ())
    )
    val wide = (forks :+ Forest.one(2L, 1L, 2L, ()) :+ Forest.one(3L, 2L, 3L, ())).foldLeft(root.join(header(1L)))(
      (b, f) => b.join(Braid(Chain.empty[Long], f))
    )
    val sealedAt2 = wide.join(Braid(Chain.of(Map(2L -> Node(1L, 2L, ()))), Forest.empty[Long]))
    assertEquals(
      sealedAt2.openZone.keys.size,
      1_001,
      "the 1 000 forks at height 2 go; block 3 and the 1 000 children wait"
    )
    assertEquals(sealedAt2.gaps, Set.empty[Long])
    assertEquals(sealedAt2, wide.unionSettled(Braid(Chain.of(Map(2L -> Node(1L, 2L, ()))), Forest.empty[Long])))
    val sealedAt3 = sealedAt2.join(Braid(Chain.of(Map(3L -> Node(2L, 3L, ()))), Forest.empty[Long]))
    assertEquals(sealedAt3.openZone.keys, Set.empty[Long], "height 3 sealed: the 1 000 children go")
