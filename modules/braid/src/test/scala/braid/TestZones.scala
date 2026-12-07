// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

final case class B(height: Long, tag: String) derives CanEqual:
  override def toString: String = s"$height$tag"

// @what: the smallest open zone. `parents` holds the link of every block seen.
final case class TestOpen(live: Set[B], parents: Map[B, B]) extends Zone[B, Unit] derives CanEqual:
  def keys: Set[B]                      = live
  def node(k: B): Option[Node[B, Unit]] = parent(k).map(Node(_, k.height, ()))
  def parent(k: B): Option[B]           = parents.get(k).filter(_ => live.contains(k))
  // @why: lazy, so the climb over a long lost chain reads it once, as Forest reads its field.
  private lazy val byHeight: Map[Long, Set[B]] = live.groupBy(_.height)
  def roots: Set[B]                            = live.filter(k => parents.get(k).forall(p => !live.contains(p)))
  def atHeight(h: Long): Set[B]                = byHeight.getOrElse(h, Set.empty)
  def lowestHeight: Option[Long]               = byHeight.keySet.minOption
  def highestHeight: Option[Long]              = byHeight.keySet.maxOption
  def only(ks: Set[B]): TestOpen               =
    TestOpen(live.intersect(ks), parents.filter((k, _) => ks.contains(k) && live.contains(k)))
  def retire(ks: Set[B]): TestOpen = copy(live = live -- ks)

  def absorb[O2 >: Unit, C](that: Zone[B, C])(f: C => O2)(using Merge[O2]): TestOpen =
    val other = TestOpen.from(that)
    TestOpen(live ++ other.live, other.parents ++ parents)

// @what: the smallest sealed zone, as a map from each block to its parent.
final case class TestSealed(chain: Map[B, B]) extends Zone[B, Unit] derives CanEqual:
  def keys: Set[B]                      = chain.keySet
  def node(k: B): Option[Node[B, Unit]] = chain.get(k).map(Node(_, k.height, ()))
  def parent(k: B): Option[B]           = chain.get(k)
  def roots: Set[B]                     = chain.keySet.filter(k => !chain.get(k).exists(chain.contains))
  def lowestHeight: Option[Long]        = chain.keySet.map(_.height).minOption
  def highestHeight: Option[Long]       = chain.keySet.map(_.height).maxOption
  def atHeight(h: Long): Set[B]         = chain.keySet.filter(_.height == h)
  def only(ks: Set[B]): TestSealed      = TestSealed(chain.filter((k, _) => ks.contains(k)))
  def retire(ks: Set[B]): TestSealed    = TestSealed(chain.filter((k, _) => !ks.contains(k)))

  def absorb[S2 >: Unit, C](that: Zone[B, C])(f: C => S2)(using Merge[S2]): TestSealed =
    TestSealed(that.keys.flatMap(k => that.parent(k).map(k -> _)).toMap ++ chain)

object TestOpen:
  val empty: TestOpen = TestOpen(Set.empty, Map.empty)

  def of(links: (B, B)*): TestOpen = TestOpen(links.map(_._1).toSet, links.toMap)

  // @what: the same zone as a TestOpen, read through the trait when it is another class.
  def from(o: Zone[B, Any]): TestOpen = o match
    case t: TestOpen => t
    case _           => TestOpen(o.keys, o.keys.flatMap(k => o.parent(k).map(k -> _)).toMap)

object TestSealed:
  val empty: TestSealed = TestSealed(Map.empty)

  def of(links: (B, B)*): TestSealed = TestSealed(links.toMap)

type TestBraid = Braid[B, Unit, Unit]

object TestBraid:
  def sealedOnly(links: (B, B)*): TestBraid = Braid(TestSealed.of(links*), TestOpen.empty)
  def open(links: (B, B)*): TestBraid       = Braid(TestSealed.empty, TestOpen.of(links*))

// @what: the reference for `join` in the tests. The union of two Braids, settled from scratch.
extension [K, S, O](a: Braid[K, S, O])
  def unionSettled(b: Braid[K, S, O])(using Merge[S], Merge[O], Absorb[O, S]): Braid[K, S, O] =
    Braid.of(a.sealedZone.union(b.sealedZone), a.openZone.union(b.openZone))

// @what: the sealed heights that hold more than one key. It reads the height of each node, not an index of the zone.
def sharedSealedHeights[K, S, O](b: Braid[K, S, O]): Map[Long, Set[K]] =
  b.sealedZone.keys.groupBy(k => b.sealedZone.node(k).fold(Long.MinValue)(_.height)).filter(_._2.size > 1)
