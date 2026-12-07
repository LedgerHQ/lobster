// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

// @what: the sealed value of an open value, when its key leaves the open zone for the sealed zone.
// @why: invariant in S. Else `Absorb[A, Nothing]` would also be an `Absorb[A, S]` for every S, and could be picked for a real sealed zone.
trait Absorb[-O, S]:
  def toSealed(o: O): S

object Absorb:
  given same[A]: Absorb[A, A] = a => a

  // @what: the sealed zone of a `Strand`. It holds no key, so no key ever moves into it.
  // @invariant: never called. A move needs a sealed key, and a zone of Nothing cannot hold one.
  given blackHole[A]: Absorb[A, Nothing] = _ => throw IllegalStateException("a Strand has no sealed zone")
