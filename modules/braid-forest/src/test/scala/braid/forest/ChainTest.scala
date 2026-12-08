// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.*
import munit.FunSuite

// @what: a Chain holds one key per height. Two keys at one height fail loudly, so `nodes` and `byHeight` never disagree.
class ChainTest extends FunSuite:

  private def c(h: Long): B = B(h, "c")
  private def x(h: Long): B = B(h, "x")

  test("a Chain built with two keys at one height fails, and names the height"):
    val e = intercept[IllegalArgumentException](Chain.of(Map(c(2) -> Node(c(1), 2, ()), x(2) -> Node(c(1), 2, ()))))
    assert(e.getMessage.contains("height 2"), e.getMessage)

  test("a union that brings a second key at one height fails"):
    val a          = Chain.of(Map(c(2) -> Node(c(1), 2, ())))
    val b          = Chain.of(Map(x(2) -> Node(c(1), 2, ())))
    val fromChain  = intercept[IllegalArgumentException](a.union(b))
    val fromForest = intercept[IllegalArgumentException](a.union(Forest.one(x(2), c(1), 2, ())))
    assert(fromChain.getMessage.contains("height 2"), fromChain.getMessage)
    assert(fromForest.getMessage.contains("height 2"), fromForest.getMessage)

  test("a union of the same key at one height is fine"):
    val a = Chain.of(Map(c(2) -> Node(c(1), 2, ())))
    assertEquals(a.union(a).keys, Set(c(2)))
