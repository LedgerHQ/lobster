// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.*

// @what: the scenarios of the core, on the shared instances, with the keys and links only (as Fresnel).
class ForestScenarioTest extends ScenarioSuite[W, Unit, Unit]:

  def key(w: W): W = w

  def seen(links: Link*): Braid[W, Unit, Unit] =
    Braid(
      Chain.empty[W],
      links
        .map(l => Forest.one(l.child, l.parent, l.child.height, ()))
        .foldLeft(Forest.empty[W]: Zone[W, Unit])(_.union(_))
    )

  def finalChain(links: Link*): Braid[W, Unit, Unit] =
    Braid(Chain.of(links.map(l => l.child -> Node(l.parent, l.child.height, ())).toMap), Forest.empty[W])

  test("a sealed block leaves no trace, and a child of a lost block waits for its height"):
    val x     = on("x")
    val state = seen(path(c(100), c(101), c(102))*).join(finalChain(Link(c(101), c(100))))
    assertEquals(state.openZone.roots, keys(c(102)))
    val forked = state.join(seen(Link(x(102), c(101)), Link(x(103), x(102)))).join(finalChain(Link(c(102), c(101))))
    assertEquals(forked.openZone.keys, keys(x(103)), "x102 is lost at the sealed height 102, height 103 is not sealed")
    assertEquals(forked.gaps, Set.empty[W], "x102 sits at the sealed tip, so nobody asks for it")
