// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

import munit.FunSuite
import munit.Location
import scala.util.Random

// @what: a block of the scenarios, before a caller turns it into its own key. Branch "c" is the canonical chain.
final case class W(height: Long, branch: String) derives CanEqual

// @what: one parent link of the scenarios.
final case class Link(child: W, parent: W) derives CanEqual

// @what: a random chain with forks. `canonical` is the final chain, `all` adds the forks.
final case class World(canonical: Seq[Link], all: Seq[Link])

// @what: the scenarios and the random laws, run once per pair of zone representations.
// @why: the laws must hold for every instance, so each caller-like instance runs the same suite.
abstract class ScenarioSuite[K, S, O](using Merge[S], Merge[O], Absorb[O, S]) extends FunSuite:

  def key(w: W): K
  // @what: open blocks, as one node reports them.
  def seen(links: Link*): Braid[K, S, O]
  // @what: a sealed zone only, as a trusted source gives its final chain.
  def finalChain(links: Link*): Braid[K, S, O]

  protected def c(h: Long): W                         = W(h, "c")
  protected def on(branch: String)(h: Long): W        = W(h, branch)
  protected def path(ws: W*): Seq[Link]               = ws.sliding(2).collect { case Seq(p, ch) => Link(ch, p) }.toSeq
  protected def keys(ws: W*): Set[K]                  = ws.map(key).toSet
  protected def sealedKeys(b: Braid[K, S, O]): Set[K] = b.sealedZone.keys
  protected def openKeys(b: Braid[K, S, O]): Set[K]   = b.openZone.keys
  protected def openRoots(b: Braid[K, S, O]): Set[K]  = b.openZone.roots

  // @what: the sealed zone holds at most one key per height. It reads the height of each node, not an index of the zone.
  protected def assertOneSealedKeyPerHeight(b: Braid[K, S, O])(using Location): Unit =
    assertEquals(sharedSealedHeights(b), Map.empty[Long, Set[K]], "two sealed keys at one height")

  // @what: every order and both groupings of the inputs give one Braid, and a join with itself changes nothing.
  protected def assertOrderFree(bs: Braid[K, S, O]*)(using Location): Braid[K, S, O] =
    val results = bs.permutations.flatMap(p => Seq(p.reduceLeft(_.join(_)), p.reduceRight(_.join(_)))).toList
    results.foreach(r => assertEquals(r, results.head))
    assertEquals(results.head.join(results.head), results.head, "idempotent")
    results.head

  test("reorg: the source seals branch b, branch a leaves with its descendant"):
    val a      = on("a")
    val b      = on("b")
    val nodeA  = seen(path(c(99), c(100), a(101), a(102))*)
    val nodeB  = seen(path(c(100), b(101), b(102), b(103))*)
    val source = finalChain(path(c(99), c(100), b(101), b(102))*)
    val result = assertOrderFree(nodeA, nodeB, source)
    assertEquals(sealedKeys(result), keys(c(100), b(101), b(102)))
    assertEquals(openKeys(result), keys(b(103)))

  test("a sealed batch arrives before the open blocks under it"):
    val source = finalChain(path((899L to 964L).map(c)*)*)
    val heads  = seen((path((959L to 966L).map(c)*) :+ Link(on("x")(963), c(962)))*)
    val result = assertOrderFree(source, heads)
    assertEquals(sealedKeys(result), (900L to 964L).map(h => key(c(h))).toSet)
    assertEquals(openKeys(result), keys(c(965), c(966)))

  test("one head per poll, in any order, gives the batch result"):
    val source = finalChain(path((899L to 964L).map(c)*)*)
    val heads  = (path((959L to 966L).map(c)*) :+ Link(on("x")(963), c(962))).map(seen(_))
    val batch  = source.join(heads.reduceLeft(_.join(_)))
    val rnd    = Random(7L)
    (1 to 20).foreach(_ => assertEquals(rnd.shuffle(source +: heads).reduceLeft(_.join(_)), batch))

  test("the same head joined many times is joined once"):
    val state = finalChain(path(c(99), c(100))*)
    val head  = seen(Link(c(101), c(100)))
    val once  = state.join(head)
    assertEquals((1 to 10).foldLeft(state)((s, _) => s.join(head)), once)
    assertEquals(openKeys(once), keys(c(101)))

  test("a gap in the sealed zone closes when the open blocks under it arrive, in any order"):
    val source = finalChain(Link(c(101), c(100)), Link(c(105), c(104)))
    val h104   = seen(Link(c(104), c(103)))
    val h102   = seen(Link(c(102), c(101)))
    val h103   = seen(Link(c(103), c(102)))
    val before = source.join(h104).join(h102)
    assertEquals(sealedKeys(before), keys(c(101), c(104), c(105)))
    assertEquals(openKeys(before), keys(c(102)), "102 waits under the gap at 103")
    val after = assertOrderFree(source, h104, h102, h103)
    assertEquals(sealedKeys(after), (101L to 105L).map(h => key(c(h))).toSet)
    assertEquals(openKeys(after), Set.empty[K])

  test("a gap in the open zone: the roots follow the links"):
    val split = seen(Link(c(103), c(102)), Link(c(101), c(100)))
    assertEquals(openRoots(split), keys(c(101), c(103)))
    val linked = split.join(seen(Link(c(102), c(101))))
    assertEquals(openRoots(linked), keys(c(101)))
    assertEquals(sealedKeys(linked), Set.empty[K])

  test("a late fork under the sealed tip leaves at once, and its child later"):
    val x      = on("x")
    val source = finalChain(path((99L to 110L).map(c)*)*)
    val late   = source.join(seen(Link(x(105), c(104))))
    assertEquals(openKeys(late), Set.empty[K])
    val later = late.join(seen(Link(x(106), x(105))))
    assertEquals(openKeys(later), Set.empty[K])
    assertEquals(assertOrderFree(source, seen(Link(x(105), c(104))), seen(Link(x(106), x(105)))), later)

  test("gaps: a sealed gap and an open gap, closed in any order"):
    val source = finalChain(Link(c(100), c(99)), Link(c(103), c(102)))
    val head   = seen(Link(c(106), c(105)))
    assertEquals(assertOrderFree(source, head).gaps, keys(c(102), c(105)), "one hop: 101 is asked once 102 arrives")
    val closed = assertOrderFree(source, head, seen(path((100L to 106L).map(c)*)*))
    assertEquals(closed.gaps, Set.empty[K])

  test("blocks one at a time give the union settled from scratch"):
    val rnd = Random(20261020L)
    (1 to 300).foreach: round =>
      val world       = randomWorld(rnd)
      val sealedLinks = world.canonical.filter(_ => rnd.nextDouble() < 0.25)
      val steps       = rnd.shuffle(world.all.map(l => seen(l)) ++ sealedLinks.map(l => finalChain(l)))
      val start       = finalChain()
      val joined      = steps.foldLeft(start)(_.join(_))
      assertEquals(joined, steps.foldLeft(start)(_.unionSettled(_)), s"round $round")
      assertOneSealedKeyPerHeight(joined)

  test("random states: join is associative, commutative and idempotent"):
    val rnd = Random(20261019L)
    (1 to 2000).foreach: round =>
      val world  = randomWorld(rnd)
      val inputs = List.fill(5)(randomBraid(rnd, world))
      val x      = inputs(0)
      val y      = inputs(1)
      val z      = inputs(2)
      val xy     = x.join(y)
      assertEquals(xy.join(z), x.join(y.join(z)), s"associative, round $round")
      assertEquals(xy, y.join(x), s"commutative, round $round")
      assertEquals(xy.join(y), xy, s"idempotent, round $round")
      assertEquals(
        rnd.shuffle(inputs).reduceLeft(_.join(_)),
        inputs.reduceRight(_.join(_)),
        s"five inputs, round $round"
      )
      assertEquals(xy, x.unionSettled(y), s"join reads the change only, round $round")
      assertEquals(xy.join(z), xy.unionSettled(z), s"the same on a join, round $round")
      Seq(xy, xy.join(z)).foreach(assertOneSealedKeyPerHeight)

  private def randomWorld(rnd: Random): World =
    val top       = 6L + rnd.nextInt(10)
    val canonical = path((-1L to top).map(c)*)
    val forks     = (0 until rnd.nextInt(5)).foldLeft(Vector.empty[Link]): (acc, i) =>
      val base =
        if acc.nonEmpty && rnd.nextDouble() < 0.3 then acc(rnd.nextInt(acc.size)).child else c(rnd.nextLong(top))
      acc ++ path((base +: (1 to 1 + rnd.nextInt(3)).map(d => W(base.height + d, s"f$i")))*)
    World(canonical, canonical ++ forks)

  // @what: a state that a node or a source can hold. The sealed part is any subset of the final chain (trust of Q1).
  private def randomBraid(rnd: Random, world: World): Braid[K, S, O] =
    finalChain(world.canonical.filter(_ => rnd.nextDouble() < 0.25)*)
      .join(seen(world.all.filter(_ => rnd.nextDouble() < 0.35)*))
