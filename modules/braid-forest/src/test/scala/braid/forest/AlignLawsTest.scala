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

// @what: the laws of `align`: the empty Braid as neutral element, symmetry, associativity, and `join` as a merged `align`.
// @why: the three states come from one universe, so all sealed blocks lie on one chain, the input that `join` trusts.
class AlignLawsTest extends ScalaCheckSuite:

  override def scalaCheckTestParameters: Test.Parameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(20_000)

  private val triples: Gen[Triple] =
    for
      u <- universes
      m <- Gen.oneOf(merges)
      x <- raws(u, randomValue)
      y <- raws(u, randomValue)
      z <- raws(u, randomValue)
    yield Triple(m, x, y, z)

  // @what: the zone and the value of every key. With `shape`, it is the whole Braid, whatever the zone classes.
  private def facts[S, O](b: Braid[Block, S, O]): Map[Block, Either[S, O]] =
    b.sealedZone.keys.flatMap(k => b.sealedZone.node(k).map(n => k -> Left(n.value))).toMap ++
      b.openZone.keys.flatMap(k => b.openZone.node(k).map(n => k -> Right(n.value))).toMap

  private def same[S, O](x: Braid[Block, S, O], y: Braid[Block, S, O]): Boolean =
    shape(x) == shape(y) && facts(x) == facts(y)

  private def nested[A, B, C](t: These[A, These[B, C]]): (Option[A], Option[B], Option[C]) =
    (t.left, t.right.flatMap(_.left), t.right.flatMap(_.right))

  private def nestedLeft[A, B, C](t: These[These[A, B], C]): (Option[A], Option[B], Option[C]) =
    (t.left.flatMap(_.left), t.left.flatMap(_.right), t.right)

  private def collapse(t: These[Int, Int])(using m: Merge[Int]): Int = t match
    case These.Left(a)    => a
    case These.Right(b)   => b
    case These.Both(a, b) => m.merge(a, b)

  property("the empty Braid is the neutral element, and align is symmetric and idempotent"):
    Prop.forAllNoShrink(triples): t =>
      given Merge[Int] = t.merge.merge
      val x            = settled(t.x)
      val y            = settled(t.y)
      val empty        = Braid.of[Block, Int, Int](Chain.empty[Block], Forest.empty[Block])
      Prop.all(
        same(x.align(empty), x.bimap(These.Left(_), These.Left(_))) :| "right unit",
        same(empty.align(x), x.bimap(These.Right(_), These.Right(_))) :| "left unit",
        same(x.align(y), y.align(x).bimap(_.swap, _.swap)) :| "symmetric",
        same(x.align(x), x.bimap(v => These.Both(v, v), v => These.Both(v, v))) :| "idempotent"
      )

  property("align is associative, up to the nesting of These"):
    Prop.forAllNoShrink(triples): t =>
      given Merge[Int] = t.merge.merge
      val x            = settled(t.x)
      val y            = settled(t.y)
      val z            = settled(t.z)
      val lhs          = x.align(y).align(z).bimap(nestedLeft, nestedLeft)
      val rhs          = x.align(y.align(z)).bimap(nested, nested)
      same(lhs, rhs) :| "associative"

  property("join is align with each Both merged: the structure for every merge, the values for a commutative one"):
    Prop.forAllNoShrink(triples): t =>
      given Merge[Int] = t.merge.merge
      val x            = settled(t.x)
      val y            = settled(t.y)
      val aligned      = x.align(y)
      val joined       = x.join(y)
      val merged       = aligned.bimap(collapse, collapse)
      Prop.all(
        (shape(aligned) == shape(joined)) :| "the structure of join",
        (shape(aligned) == shape(Braid.of(aligned.sealedZone, aligned.openZone))) :| "stays settled",
        aligned.openZone.keys.forall(k =>
          aligned.openZone.node(k).exists(n => n.value.left.isDefined == x.openZone.keys(k))
        ) :|
          "the left side holds the open keys of x",
        (t.merge.name != "max" || facts(merged) == facts(joined)) :| "the values of join, on a commutative merge"
      )

  test("a key open on the left and sealed on the right becomes sealed, each side with its own conversion"):
    given Merge[Int]    = (a, _) => a
    given Merge[String] = (a, _) => a
    val root            = Block(1, 0)
    val k               = Block(2, 0)
    val child           = Block(3, 0)
    val left            = Braid.of[Block, Int, Int](Chain.empty[Block], Forest.one(k, root, 2, 7))
    val right           = Braid.of[Block, String, String](
      Chain.of(Map(k -> Node(root, 2L, "k"), child -> Node(k, 3L, "c"))),
      Forest.empty[Block]
    )
    val aligned = left.align(right)
    assertEquals(aligned.openZone.keys, Set.empty[Block])
    assertEquals(aligned.sealedZone.node(k).map(_.value), Some(These.Both(7, "k")))
    assertEquals(aligned.sealedZone.node(child).map(_.value), Some(These.Right("c")))

  test("each side uses its conversion when a Both value becomes sealed"):
    given Merge[Int]          = (a, _) => a
    given Merge[String]       = (a, _) => a
    given Absorb[Int, String] = i => s"left:$i"
    given Absorb[String, Int] = _.length
    val root                  = Block(1, 0)
    val k                     = Block(2, 0)
    val child                 = Block(3, 0)
    val tip                   = Block(4, 0)
    val leftOpen              = Forest.one(k, root, 2, 7).union(Forest.one(child, k, 3, 8))
    val left                  = Braid.of[Block, String, Int](Chain.empty[Block], leftOpen)
    val right = Braid.of[Block, Int, String](Chain.of(Map(tip -> Node(child, 4L, 99))), Forest.one(k, root, 2, "right"))
    val aligned = left.align(right)
    assertEquals(aligned.openZone.keys, Set.empty[Block])
    assertEquals(aligned.sealedZone.node(k).map(_.value), Some(These.Both("left:7", 5)))
    assertEquals(aligned.sealedZone.node(child).map(_.value), Some(These.Left("left:8")))
    assertEquals(aligned.sealedZone.node(tip).map(_.value), Some(These.Right(99)))

  // @what: x seals 9 and 8 of branch 1 under z, and y seals 8 of branch 0. Two by two they align. All three cannot, in any order.
  test("three Braids that align two by two can still fail together: compatibility is not pairwise"):
    given Merge[Int]      = (a, _) => a
    val (o8, o9, s10, c8) = (Block(8, 1), Block(9, 1), Block(10, 1), Block(8, 0))
    val x                 =
      Braid.of[Block, Int, Int](Chain.empty[Block], Forest.one(o8, Block(7, 0), 8, 0).union(Forest.one(o9, o8, 9, 0)))
    val z = Braid.of[Block, Int, Int](Chain.of(Map(s10 -> Node(o9, 10L, 0))), Forest.empty[Block])
    val y = Braid.of[Block, Int, Int](Chain.of(Map(c8 -> Node(Block(7, 0), 8L, 0))), Forest.empty[Block])
    assertEquals(x.align(z).sealedZone.keys, Set(o8, o9, s10))
    assertEquals(x.align(y).openZone.keys, Set(o9))
    assertEquals(z.align(y).sealedZone.keys, Set(s10, c8))
    val _ = intercept[IllegalArgumentException](x.align(z).align(y))
    val _ = intercept[IllegalArgumentException](x.align(z.align(y)))
