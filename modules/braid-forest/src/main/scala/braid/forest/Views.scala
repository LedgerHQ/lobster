// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.Braid

extension [K, S, O](b: Braid[K, S, O])

  // @what: a view. It maps the sealed values with g and the open values with f, and keeps every key, link and zone.
  // @why: in braid.forest, not on the traits. A zone class with one fixed value type cannot hold a mapped value.
  // @invariant: the view is a Chain and a Forest. A zone of another class is read through the trait first, in O(n).
  def bimap[S2, O2](g: S => S2, f: O => O2): Braid[K, S2, O2] =
    Braid(Chain.from(b.sealedZone).mapValues(g), Forest.from(b.openZone).mapValues(f))
