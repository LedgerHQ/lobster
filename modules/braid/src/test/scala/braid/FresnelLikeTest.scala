// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

// @what: one row of `sealed_block` as Fresnel reads it from ClickHouse, with hex hashes.
final case class ChRow(height: Long, hash: String, parentHash: String) derives CanEqual

// @what: the Fresnel-like open zone. The live hashes, and every parent link and height seen.
final case class Heads(live: Set[String], links: Map[String, String], heights: Map[String, Long])
    extends Zone[String, Unit] derives CanEqual:
  def keys: Set[String]                           = live
  def node(k: String): Option[Node[String, Unit]] = parent(k).map(Node(_, heights(k), ()))
  def parent(k: String): Option[String]           = links.get(k).filter(_ => live.contains(k))
  def roots: Set[String]                          = live.filter(k => links.get(k).forall(p => !live.contains(p)))
  def atHeight(h: Long): Set[String]              = live.filter(k => heights.get(k).contains(h))
  def lowestHeight: Option[Long]                  = live.flatMap(heights.get).minOption
  def highestHeight: Option[Long]                 = live.flatMap(heights.get).maxOption

  def only(ks: Set[String]): Heads =
    val kept = live.intersect(ks)
    Heads(kept, links.filter((k, _) => kept.contains(k)), heights.filter((k, _) => kept.contains(k)))

  def retire(ks: Set[String]): Heads = copy(live = live -- ks)

  def absorb[O2 >: Unit, C](that: Zone[String, C])(f: C => O2)(using Merge[O2]): Heads =
    val other = Heads.from(that)
    Heads(live ++ other.live, other.links ++ links, other.heights ++ heights)

// @what: the Fresnel-like sealed zone. It holds the rows of `sealed_block`, sorted by height.
final case class ChRows(rows: Vector[ChRow]) extends Zone[String, Unit] derives CanEqual:
  lazy val byHash: Map[String, ChRow] = rows.map(r => r.hash -> r).toMap
  lazy val byHeight: Map[Long, ChRow] = rows.map(r => r.height -> r).toMap

  def keys: Set[String]                           = byHash.keySet
  def node(k: String): Option[Node[String, Unit]] = byHash.get(k).map(r => Node(r.parentHash, r.height, ()))
  def parent(k: String): Option[String]           = byHash.get(k).map(_.parentHash)
  def roots: Set[String]                          = byHash.keySet.filter(k => !byHash.contains(byHash(k).parentHash))
  def lowestHeight: Option[Long]                  = rows.headOption.map(_.height)
  def highestHeight: Option[Long]                 = rows.lastOption.map(_.height)
  def atHeight(h: Long): Set[String]              = byHeight.get(h).map(_.hash).toSet
  def only(ks: Set[String]): ChRows               = ChRows(rows.filter(r => ks.contains(r.hash)))
  def retire(ks: Set[String]): ChRows             = ChRows(rows.filterNot(r => ks.contains(r.hash)))

  def absorb[S2 >: Unit, C](that: Zone[String, C])(f: C => S2)(using Merge[S2]): ChRows =
    withRows(that.keys.flatMap(k => that.node(k).map(n => ChRow(n.height, k, n.parent))))

  // @what: these rows win over `more` at one height.
  private def withRows(more: Iterable[ChRow]): ChRows = ChRows(
    (more.map(r => r.height -> r).toMap ++ byHeight).values.toVector.sortBy(_.height)
  )

object Heads:
  val empty: Heads = Heads(Set.empty, Map.empty, Map.empty)

  // @what: the same zone as Heads, read through the trait when it is another class.
  def from(o: Zone[String, Any]): Heads = o match
    case h: Heads => h
    case _        =>
      val nodes = o.keys.flatMap(k => o.node(k).map(k -> _)).toMap
      Heads(o.keys, nodes.map((k, n) => k -> n.parent), nodes.map((k, n) => k -> n.height))

object ChRows:
  val empty: ChRows = ChRows(Vector.empty)

  def from(s: Zone[String, Any]): ChRows = s match
    case c: ChRows => c
    case _ => ChRows(s.keys.flatMap(k => s.node(k).map(n => ChRow(n.height, k, n.parent))).toVector.sortBy(_.height))

class FresnelLikeTest extends ScenarioSuite[String, Unit, Unit]:

  def key(w: W): String = f"0x${w.height}%06x${w.branch}"

  def seen(links: Link*): Braid[String, Unit, Unit] =
    Braid(
      ChRows.empty,
      Heads(
        links.map(l => key(l.child)).toSet,
        links.map(l => key(l.child) -> key(l.parent)).toMap,
        links.map(l => key(l.child) -> l.child.height).toMap
      )
    )

  def finalChain(links: Link*): Braid[String, Unit, Unit] =
    Braid(
      ChRows(links.map(l => ChRow(l.child.height, key(l.child), key(l.parent))).toVector.sortBy(_.height)),
      Heads.empty
    )

  test("two poll windows of sealed rows and the heads, in any order"):
    val window1 = finalChain(path((899L to 930L).map(c)*)*)
    val window2 = finalChain(path((930L to 964L).map(c)*)*)
    val heads   = seen((path((960L to 966L).map(c)*) :+ Link(on("x")(965), c(964)))*)
    val result  = assertOrderFree(window1, window2, heads)
    assertEquals(result.sealedZone.keys.flatMap(result.sealedZone.node).map(_.height), (900L to 964L).toSet)
    assertEquals(
      result.openZone.keys,
      Set(key(c(965)), key(c(966)), key(on("x")(965))),
      "a fork over the sealed tip stays open"
    )
