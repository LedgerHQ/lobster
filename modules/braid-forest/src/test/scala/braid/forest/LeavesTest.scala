// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.*
import braid.forest.BraidGen.*
import munit.ScalaCheckSuite
import org.scalacheck.Prop
import org.scalacheck.Prop.propBoolean
import org.scalacheck.Test

// @what: the tips and the anchors of an open zone, as `BlockChoicePolicy` reads them from Fourchette.
// @ref: @/docs/study/2026-W45-braid-fresnel-step7/README.md
class LeavesTest extends ScalaCheckSuite:

  override def scalaCheckTestParameters: Test.Parameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(5_000)

  private given Merge[Unit] = (_, _) => ()

  private def open(links: (String, String, Long)*): Zone[String, Unit] =
    links.map((k, p, h) => Forest.one(k, p, h, ())).foldLeft(Forest.empty[String]: Zone[String, Unit])(_.union(_))

  test("the leaves of a fork are both tips"):
    val z = open(("a", "g", 1), ("b1", "a", 2), ("b2", "a", 2), ("c1", "b1", 3))
    assertEquals(Forest.leaves(z), Set("c1", "b2"))
    assertEquals(Forest.anchor(z, "c1"), Some(Anchor("g", 0)))
    assertEquals(Forest.anchor(z, "b2"), Some(Anchor("g", 0)))

  test("a chain has one leaf"):
    val z = open(("a", "g", 10), ("b", "a", 11), ("c", "b", 12))
    assertEquals(Forest.leaves(z), Set("c"))
    assertEquals(Forest.anchor(z, "c"), Some(Anchor("g", 9)))

  test("the anchor of an isolated block is its parent, at its height minus one"):
    val z = open(("a", "g", 10), ("x", "w", 20))
    assertEquals(Forest.leaves(z), Set("a", "x"))
    assertEquals(Forest.anchor(z, "x"), Some(Anchor("w", 19)))

  test("a key outside the zone has no anchor, and the empty zone has no leaf"):
    assertEquals(Forest.anchor(open(("a", "g", 1)), "g"), None)
    assertEquals(Forest.leaves(Forest.empty[String]), Set.empty[String])

  test("a self-linked open key has no anchor and is not a leaf"):
    val z = open(("a", "a", 1))
    assertEquals(Forest.anchor(z, "a"), None)
    assertEquals(Forest.leaves(z), Set.empty[String])

  test("a self-linked root with a child terminates: the child is the leaf and has no anchor"):
    val z = open(("a", "a", 1), ("b", "a", 2))
    assertEquals(Forest.leaves(z), Set("b"))
    assertEquals(Forest.anchor(z, "b"), None)
    assertEquals(Forest.anchor(z, "a"), None)

  test("a two-key cycle has no anchors"):
    val z = open(("a", "b", 1), ("b", "a", 2))
    assertEquals(Forest.anchor(z, "a"), None)
    assertEquals(Forest.anchor(z, "b"), None)

  property("on random Braids, leaves have no open child and each anchor is the parent of the root under the key"):
    given Merge[Int] = (a, _) => a
    Prop.forAllNoShrink(universes.flatMap(u => raws(u, randomValue))): r =>
      val z                          = settled(r).openZone
      val leaves                     = Forest.leaves(z)
      val childless                  = z.keys.filter(k => z.keys.forall(c => !z.parent(c).contains(k)))
      def rootUnder(k: Block): Block = LazyList.iterate(k)(c => z.parent(c).get).find(z.roots.contains).get
      val anchorsOk                  = z.keys.forall: k =>
        val root = z.node(rootUnder(k)).get
        Forest.anchor(z, k).contains(Anchor(root.parent, root.height - 1)) && !z.keys.contains(root.parent)
      val everyRootReached = z.roots.flatMap(z.parent) == leaves.flatMap(Forest.anchor(z, _)).map(_.key)
      Prop.all(
        (leaves == childless) :| "leaves are the keys with no open child",
        anchorsOk :| "the anchor of a key is the parent of its root",
        everyRootReached :| "each root is under at least one leaf"
      )
