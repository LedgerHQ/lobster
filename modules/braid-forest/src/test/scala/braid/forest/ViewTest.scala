// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.*
import braid.forest.BraidGen.*
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop
import org.scalacheck.Prop.propBoolean
import org.scalacheck.Test

// @what: the map of a view, by name so that a failure says which one.
final case class NamedView(name: String, h: Int => String):
  override def toString: String = name

final case class ViewCase(merge: NamedMerge, view: NamedView, x: Raw, y: Raw)

// @what: a view keeps the structure for any map. For a fact value, the view of a join is the join of the views.
class ViewTest extends ScalaCheckSuite:

  override def scalaCheckTestParameters: Test.Parameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(20_000)

  private val views: Seq[NamedView] = Seq(
    NamedView("show", i => s"v$i"),
    NamedView("mod3", i => (i % 3).toString),
    NamedView("const", _ => "x")
  )

  // @why: a fact has one value per key, so the merge that keeps the first value loses nothing.
  private given Merge[String] = (a, _) => a

  private def cases(merges: Seq[NamedMerge], value: Block => Gen[Int]): Gen[ViewCase] =
    for
      u <- universes
      m <- Gen.oneOf(merges)
      v <- Gen.oneOf(views)
      x <- raws(u, value)
      y <- raws(u, value)
    yield ViewCase(m, v, x, y)

  property("a view keeps the structure, for any value, merge and map"):
    Prop.forAllNoShrink(cases(merges, randomValue)): c =>
      given Merge[Int] = c.merge.merge
      val x            = settled(c.x)
      val y            = settled(c.y)
      val xy           = x.join(y)
      val h            = c.view.h
      Prop.all(
        (shape(x.bimap(h, h)) == shape(x)) :| "one input",
        (shape(xy.bimap(h, h)) == shape(xy)) :| "a join",
        (shape(x.bimap(h, h).join(y.bimap(h, h))) == shape(xy)) :| "the join of the views"
      )

  // @why: a merge that is not idempotent (31a+b) changes a fact that two inputs both hold, so it is not in this property.
  property("for a fact value, the view of a join is the join of the views, in any order"):
    Prop.forAllNoShrink(cases(merges.filter(_.name != "31a+b"), factValue)): c =>
      given Merge[Int] = c.merge.merge
      val x            = settled(c.x)
      val y            = settled(c.y)
      val h            = c.view.h
      x.join(y).bimap(h, h) == y.bimap(h, h).join(x.bimap(h, h))

  test("a view of another zone class is a Chain and a Forest with the same structure"):
    val c99   = B(99, "c")
    val c100  = B(100, "c")
    val c101  = B(101, "c")
    val other = TestBraid.sealedOnly(c100 -> c99).join(TestBraid.open(c101 -> c100, B(101, "x") -> c100))
    val view  = other.bimap(_ => 1, _ => "open")
    assertEquals(view.sealedZone, Chain.of(Map(c100 -> Node(c99, 100, 1))))
    assertEquals(view.openZone.keys, other.openZone.keys)
    assertEquals(view.openZone.node(c101), Some(Node(c100, 101, "open")))
