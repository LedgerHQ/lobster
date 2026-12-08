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

final case class Triple(merge: NamedMerge, x: Raw, y: Raw, z: Raw)

type IntBraid = Braid[Block, Int, Int]

// @what: the three laws of join on the structure, with random values and a merge that can break every law on the values.
class JoinLawsTest extends ScalaCheckSuite:

  override def scalaCheckTestParameters: Test.Parameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(200_000)

  private val triples: Gen[Triple] =
    for
      u <- universes
      m <- Gen.oneOf(merges)
      x <- raws(u, randomValue)
      y <- raws(u, randomValue)
      z <- raws(u, randomValue)
    yield Triple(m, x, y, z)

  // @what: the stored indexes agree with the nodes.
  private def wellFormed(b: IntBraid): Boolean =
    val o = Forest.from(b.openZone)
    val s = Chain.from(b.sealedZone)
    o.roots == o.nodes.keySet.filter(k => !o.nodes.contains(o.nodes(k).parent)) &&
    o.byHeight.keySet.forall(h => !s.byHeight.contains(h)) &&
    s.roots == s.nodes.keySet.filter(k => !s.nodes.contains(s.nodes(k).parent)) &&
    s.byHeight.values.toSet == s.nodes.keySet &&
    s.byHeight.forall((h, k) => s.nodes(k).height == h) &&
    o.byHeight == Nodes.heights(o.nodes)

  property("join is associative, commutative and idempotent on the structure"):
    Prop.forAllNoShrink(triples): t =>
      given Merge[Int] = t.merge.merge
      val x            = settled(t.x)
      val y            = settled(t.y)
      val z            = settled(t.z)
      val xy           = x.join(y)
      val all          = Seq(x, y, z, xy, xy.join(z), x.join(y.join(z)), x.join(raw(t.z)))
      Prop.all(
        all.forall(wellFormed) :| "well formed",
        (shape(xy.join(z)) == shape(x.join(y.join(z)))) :| "associative",
        (shape(xy) == shape(y.join(x))) :| "commutative",
        (shape(xy.join(y)) == shape(xy)) :| "idempotent",
        all.forall(b =>
          b.gaps.forall(g => !b.sealedZone.keys.contains(g) && !b.openZone.keys.contains(g))
        ) :| "gaps are unknown blocks",
        (xy.gaps == y.join(x).gaps) :| "gaps do not depend on the order",
        (shape(xy) == shape(x.unionSettled(y))) :| "join reads the change only, on a settled change",
        (shape(x.join(raw(t.z))) == shape(x.unionSettled(raw(t.z)))) :| "join reads the change only, on a raw change"
      )
