// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

import munit.FunSuite
import scala.compiletime.testing.typeChecks

// @what: the black-hole Absorb serves only a sealed zone of Nothing, so it can never throw in a real Braid.
// @why: Absorb is invariant in S. If S were covariant, `Absorb[A, Nothing]` would also be an `Absorb[A, S]` for every S.
class AbsorbTest extends FunSuite:

  test("no core instance is an Absorb into a real sealed value"):
    assert(!typeChecks("summon[braid.Absorb[Int, Unit]]"), "the black-hole instance must not serve a Unit sealed zone")

  test("the core gives the black hole for a Strand, and the identity for equal types"):
    assert(typeChecks("summon[braid.Absorb[Int, Nothing]]"))
    assert(typeChecks("summon[braid.Absorb[Int, Int]]"))
