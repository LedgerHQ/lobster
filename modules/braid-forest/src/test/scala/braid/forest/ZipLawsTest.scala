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

// @what: the laws of `zip`: `Everywhere` as neutral element, symmetry, idempotence, associativity, and a settled view.
// @why: the three states come from one universe, so all sealed blocks lie on one chain, the input that `join` trusts.
class ZipLawsTest extends ScalaCheckSuite:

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

  private def sameView[S, O](x: Option[Braid[Block, S, O]], y: Option[Braid[Block, S, O]]): Boolean =
    x.zip(y).exists(same(_, _))

  private def flatL[A, B, C](v: ((A, B), C)) = (v._1._1, v._1._2, v._2)
  private def flatR[A, B, C](v: (A, (B, C))) = (v._1, v._2._1, v._2._2)

  private def carrier[S, O](z: Zip[Block, S, O]): Option[Braid[Block, Option[S], Option[O]]] = z match
    case Zip.Aligned(c)       => Some(c)
    case Zip.Everywhere(_, _) => None

  property("Everywhere is the neutral element on both sides"):
    Prop.forAllNoShrink(triples): t =>
      given Merge[Int] = t.merge.merge
      val x            = settled(t.x)
      val unit         = Zip.Everywhere[Block, Unit, Unit]((), ())
      Prop.all(
        sameView(unit.zip(Zip.of(x)).view.map(_.bimap(_._2, _._2)), Some(x)) :| "left unit",
        sameView(Zip.of(x).zip(unit).view.map(_.bimap(_._1, _._1)), Some(x)) :| "right unit",
        (unit.zip(unit) == Zip.Everywhere[Block, (Unit, Unit), (Unit, Unit)](((), ()), ((), ()))) :| "unit with unit"
      )

  property("zip is symmetric, idempotent and associative, on the view and on the carrier"):
    Prop.forAllNoShrink(triples): t =>
      given Merge[Int] = t.merge.merge
      val (x, y, z)    = (Zip.of(settled(t.x)), Zip.of(settled(t.y)), Zip.of(settled(t.z)))
      val lhs          = x.zip(y).zip(z)
      val rhs          = x.zip(y.zip(z))
      Prop.all(
        sameView(x.zip(y).view, y.zip(x).view.map(_.bimap(_.swap, _.swap))) :| "symmetric",
        sameView(x.zip(x).view, x.view.map(_.bimap(v => (v, v), v => (v, v)))) :| "idempotent",
        sameView(lhs.view.map(_.bimap(flatL, flatL)), rhs.view.map(_.bimap(flatR, flatR))) :| "associative view",
        carrier(lhs).zip(carrier(rhs)).exists((l, r) => shape(l) == shape(r)) :| "associative carrier"
      )

  property("the view of two Braids holds the Both keys of align, and it is settled"):
    Prop.forAllNoShrink(triples): t =>
      given Merge[Int]                 = t.merge.merge
      given Merge[(Int, Int)]          = (a, _) => a
      val x                            = settled(t.x)
      val y                            = settled(t.y)
      val aligned                      = x.align(y)
      def isBoth[A, B](v: These[A, B]) = v.left.isDefined && v.right.isDefined
      val bothKeys = aligned.sealedZone.keys.filter(k => aligned.sealedZone.node(k).exists(n => isBoth(n.value))) ++
        aligned.openZone.keys.filter(k => aligned.openZone.node(k).exists(n => isBoth(n.value)))
      Zip
        .of(x)
        .zip(Zip.of(y))
        .view
        .fold(Prop.falsified): v =>
          Prop.all(
            (v.sealedZone.keys ++ v.openZone.keys == bothKeys) :| "the Both keys of align",
            (shape(v) == shape(Braid.of(v.sealedZone, v.openZone))) :| "settled"
          )

  // @what: block 4 of z links key 3 to the sealed block 5. An eager zip of y and z drops 4 first, so 3 stays open, and the groupings differ.
  test("an eager zip is not associative: the dropped one-sided blocks carry the seal"):
    given Merge[Int]     = (_, b) => b
    def chain(hs: Long*) = hs.map(h => Block(h, 0) -> Node(Block(h - 1, 0), h, 0)).toMap
    val x                = settled(Raw(chain(1, 5, 7), chain(0, 3, 6)))
    val y                = settled(Raw(chain(0), chain(1, 3, 5)))
    val z                = settled(Raw(Map.empty, chain(0, 2, 3, 4, 5)))
    // @what: the eager zip reads the view after each pair, so the next zip never sees the one-sided blocks.
    def eager[S, O](a: Zip[Block, S, O]): Zip[Block, S, O] = Zip.of(a.view.get)
    val (zx, zy, zz)                                       = (Zip.of(x), Zip.of(y), Zip.of(z))
    val left                                               = eager(eager(zx.zip(zy)).zip(zz)).view.get
    val right                                              = eager(zx.zip(eager(zy.zip(zz)))).view.get
    assert(left.sealedZone.keys.contains(Block(3, 0)), "the left grouping seals 3")
    assert(right.openZone.keys.contains(Block(3, 0)), "the right grouping leaves 3 open")
    val lazyL = zx.zip(zy).zip(zz).view.get
    val lazyR = zx.zip(zy.zip(zz)).view.get
    assertEquals(lazyL.sealedZone.keys, lazyR.sealedZone.keys)
    assertEquals(lazyL.openZone.keys, lazyR.openZone.keys)
