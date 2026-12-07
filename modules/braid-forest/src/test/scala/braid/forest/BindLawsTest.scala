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

// @what: one law case. A universe, a raw state, and one block of the universe for the left identity.
final case class BindCase(u: Universe, r: Raw, a: Block)

// @what: is a Braid a monad in its open value? The laws of a candidate `bind`, and the case where each law breaks.
// @why: `pure` needs a key, a parent and a height. So it exists only for a value that names its block, here the key itself.
// @why: `bind` joins Braids, so it needs `Absorb[O2, S]` in context. A stored `O => S` field breaks the covariance of O.
// @ref: [[Braid]]
class BindLawsTest extends ScalaCheckSuite:

  override def scalaCheckTestParameters: Test.Parameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(20_000)

  // @why: every value is the key of its block (Q8), so two inputs agree on every shared key and the merge never decides.
  private given Merge[Block] = (a, _) => a

  // @what: the candidate. It joins the Braids of every open value onto the sealed zone, and drops the open zone.
  extension [S, O](b: Braid[Block, S, O])
    private def bind[O2](f: O => Braid[Block, S, O2])(using Merge[S], Merge[O2], Absorb[O2, S]): Braid[Block, S, O2] =
      b.openZone.keys.toSeq
        .flatMap(b.openZone.node)
        .map(n => f(n.value))
        .foldLeft(Braid.of[Block, S, O2](b.sealedZone, Forest.empty[Block]))(_.join(_))

  // @what: the unit. One open block, with its parent and its height from the universe.
  private def pure[S](u: Universe)(k: Block)(using Merge[S], Absorb[Block, S]): Braid[Block, S, Block] =
    Braid.of(Chain.empty[Block], Forest.one(k, u.all(k), k.height, k))

  private def openOf(links: Iterable[(Block, Block)]): Zone[Block, Block] =
    links.map((k, p) => Forest.one(k, p, k.height, k)).foldLeft(Forest.empty[Block]: Zone[Block, Block])(_.union(_))

  private def sealedOf(links: Iterable[(Block, Block)]): Chain[Block, Block] =
    Chain.of(links.map((k, p) => k -> Node(p, k.height, k)).toMap)

  // @what: the state of a raw input, with the key of each block as its value.
  private def keyed(r: Raw): Braid[Block, Block, Block] =
    Braid.of(sealedOf(r.sealedBlocks.map((k, n) => k -> n.parent)), openOf(r.openBlocks.map((k, n) => k -> n.parent)))

  // @what: the open blocks of a raw input, as a Strand.
  private def strand(r: Raw): Strand[Block, Block] =
    Braid.of[Block, Nothing, Block](Chain.empty[Block], openOf(r.openBlocks.map((k, n) => k -> n.parent)))

  // @what: two maps of the associativity law. f reads the children of a block, g its parent.
  private def children(u: Universe, k: Block)   = u.all.filter((_, p) => p == k)
  private def withParent(u: Universe, k: Block) =
    u.all.get(k).filter(u.all.contains).map(p => p -> u.all(p)).toMap + (k -> u.all(k))

  // @what: the same Braid, values included.
  // @why: `shape` stores () in place of each value, so an identity can hold for a wrong value.
  private def same[S, O](x: Braid[Block, S, O], y: Braid[Block, S, O]): Boolean =
    def nodes[A](z: Zone[Block, A]): Map[Block, Node[Block, A]] =
      z.keys.flatMap(k => z.node(k).map(k -> _)).toMap
    nodes(x.sealedZone) == nodes(y.sealedZone) &&
    nodes(x.openZone) == nodes(y.openZone) &&
    x.sealedZone.roots == y.sealedZone.roots &&
    x.openZone.roots == y.openZone.roots

  private def valuesAreKeys[S, O](b: Braid[Block, S, O]): Boolean =
    b.openZone.keys.forall(k => b.openZone.node(k).exists(_.value == k)) &&
      b.sealedZone.keys.forall(k => b.sealedZone.node(k).exists(_.value == k))

  private val cases: Gen[BindCase] =
    for
      u <- universes
      r <- raws(u, factValue)
      a <- Gen.oneOf(u.all.keys.toSeq)
    yield BindCase(u, r, a)

  property("a Strand of key values is a monad: left identity, right identity and associativity"):
    Prop.forAllNoShrink(cases): c =>
      val b                                = strand(c.r)
      val f: Block => Strand[Block, Block] = k => Braid.of(Chain.empty[Block], openOf(children(c.u, k)))
      val g: Block => Strand[Block, Block] = k => Braid.of(Chain.empty[Block], openOf(withParent(c.u, k)))
      val lhs                              = b.bind(f).bind(g)
      val rhs                              = b.bind(x => f(x).bind(g))
      Prop.all(
        same(pure[Nothing](c.u)(c.a).bind(f), f(c.a)) :| "left identity",
        same(b.bind(pure[Nothing](c.u)), b) :| "right identity",
        same(lhs, rhs) :| "associativity",
        Seq(lhs, rhs).forall(valuesAreKeys) :| "values stay keys"
      )

  property("a Braid with a sealed zone keeps both identities, with a map that seals blocks"):
    Prop.forAllNoShrink(cases): c =>
      val b = keyed(c.r)
      // @why: the canonical parent of a block goes to the sealed zone, so `bind` moves and drops open blocks.
      val f: Block => Braid[Block, Block, Block] = k =>
        val p            = c.u.all(k)
        val sealedParent = c.u.canonical.get(p).filter(_ => c.u.canonical.contains(k)).map(pp => p -> pp)
        Braid.of(sealedOf(sealedParent), openOf(children(c.u, k)))
      Prop.all(
        same(pure[Block](c.u)(c.a).bind(f), f(c.a)) :| "left identity",
        same(b.bind(pure[Block](c.u)), b) :| "right identity"
      )

  // @what: the first bind seals y at height 5, so x at height 5 is lost before g reads it. The nested bind reads x first.
  test("associativity breaks once a map seals a block: settle drops an open block before the next map reads it"):
    val root                                   = Block(3, 0)
    val a1                                     = Block(4, 0)
    val a2                                     = Block(4, 1)
    val x                                      = Block(5, 1)
    val y                                      = Block(5, 0)
    val b: Braid[Block, Block, Block]          = Braid.of(Chain.empty[Block], openOf(Seq(a1 -> root, a2 -> root)))
    val f: Block => Braid[Block, Block, Block] = k =>
      if k == a2 then Braid.of(Chain.empty[Block], openOf(Seq(x -> a2)))
      else Braid.of(sealedOf(Seq(y -> a1)), Forest.empty[Block])
    val g: Block => Braid[Block, Block, Block] = k =>
      val child = Block(k.height + 1, k.branch)
      Braid.of(Chain.empty[Block], openOf(Seq(child -> k)))
    val lhs = b.bind(f).bind(g)
    val rhs = b.bind(k => f(k).bind(g))
    assertEquals(lhs.sealedZone.keys, Set(y))
    assertEquals(lhs.openZone.keys, Set.empty[Block])
    assertEquals(rhs.sealedZone.keys, Set(y))
    assertEquals(rhs.openZone.keys, Set(Block(6, 1)))

  // @what: pins that an identity sees a wrong value. `shape` erases it, so this case would pass there.
  test("same rejects two braids that differ only by a value"):
    val key        = Block(1, 0)
    val parent     = Block(0, 0)
    val openKept   = Braid.of[Block, Block, Block](Chain.empty[Block], Forest.one(key, parent, key.height, key))
    val openWrong  = Braid.of[Block, Block, Block](Chain.empty[Block], Forest.one(key, parent, key.height, Block(9, 9)))
    val sealedKept =
      Braid.of[Block, Block, Block](Chain.of(Map(key -> Node(parent, key.height, key))), Forest.empty[Block])
    val sealedWrong =
      Braid.of[Block, Block, Block](Chain.of(Map(key -> Node(parent, key.height, Block(9, 9)))), Forest.empty[Block])
    assertEquals(shape(openKept), shape(openWrong))
    assertEquals(shape(sealedKept), shape(sealedWrong))
    assert(!same(openKept, openWrong))
    assert(!same(sealedKept, sealedWrong))

  test("a stored O => S field breaks the covariance of O, so the conversion stays a given"):
    val errors = compileErrors("final case class Stored[+S, +O](toSealed: O => S)")
    assert(errors.contains("contravariant position"), errors)
