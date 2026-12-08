// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.*
import munit.FunSuite

// @what: a Braid of Chain and Forest joins a Braid of other classes. The result keeps the class of the left side.
class MixedZonesTest extends FunSuite:

  private def c(h: Long): B = B(h, "c")
  private def x(h: Long): B = B(h, "x")

  private val shared: Braid[B, Unit, Unit] =
    Braid(Chain.of(Map(c(100) -> Node(c(99), 100, ()))), Forest.one(c(101), c(100), 101, ()))

  private val test: Braid[B, Unit, Unit] =
    TestBraid.open(c(102) -> c(101), x(101) -> c(100)).join(TestBraid.sealedOnly(c(101) -> c(100)))

  test("the structure does not depend on the order, the class does"):
    val ab = shared.join(test)
    val ba = test.join(shared)
    assertEquals(ab.sealedZone.keys, Set(c(100), c(101)))
    assertEquals(ab.openZone.keys, Set(c(102)))
    assertEquals(ba.sealedZone.keys, ab.sealedZone.keys)
    assertEquals(ba.openZone.keys, ab.openZone.keys)
    assertEquals(ba.openZone.roots, ab.openZone.roots)
    assert(ab.sealedZone.isInstanceOf[Chain[?, ?]] && ab.openZone.isInstanceOf[Forest[?, ?]])
    assert(ba.sealedZone.isInstanceOf[TestSealed] && ba.openZone.isInstanceOf[TestOpen])
