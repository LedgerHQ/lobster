// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.cache

import cats.effect.IO
import cats.effect.Ref
import cats.syntax.all.*
import fs2.Chunk
import io.circe.Json
import io.circe.syntax.*
import lobster.Fixtures
import lobster.RequestID
import lobster.cache.CachePolicies.Policy
import lobster.cache.ResponseCache.Entry
import lobster.cache.ResponseCache.Key
import lobster.desc.*
import scala.concurrent.duration.*

class CachePoliciesTest extends munit.CatsEffectSuite {

  private final case class Stub(
      entries: Ref[IO, Map[Key, Entry]],
      ttls: Ref[IO, List[Option[FiniteDuration]]],
      reads: Ref[IO, List[List[Key]]],
      failure: Option[Throwable],
      maxBytes: Long
  ) extends ResponseCache:
    def getAll(keys: List[Key]): IO[Map[Key, Entry]] =
      reads.update(_ :+ keys) *> failure.traverse_(IO.raiseError) *> entries.get.map(
        _.filter((k, _) => keys.contains(k))
      )
    def put(
        key: Key,
        bytes: Array[Byte],
        id: RequestID,
        bounds: (Int, Int),
        ttl: Option[FiniteDuration],
        metadata: Option[Chunk[Byte]]
    ): IO[Unit] =
      failure.traverse_(IO.raiseError) *> ttls.update(_ :+ ttl) *>
        entries.update(_ + (key -> Entry(bytes, id, bounds, java.time.Duration.ZERO, bytes.length, metadata)))
    def cleanUp: IO[Unit] = IO.unit

  private def stub(failure: Option[Throwable] = None, maxBytes: Long = 1024L): IO[Stub] =
    (IO.ref(Map.empty[Key, Entry]), IO.ref(List.empty[Option[FiniteDuration]]), IO.ref(List.empty[List[Key]]))
      .mapN(Stub(_, _, _, failure, maxBytes))

  private def policy(method: String = ".*", ttl: FiniteDuration = 1.second): CachePolicyDesc =
    CachePolicyDesc(connector = "c", methods = List(RegexPattern(method)), ttl = ttl)

  private def key(method: String, params: Json*): Key = Key("cache", method, Some(Json.fromValues(params)))

  extension (cache: CachePolicies)
    private def store(key: Key, result: String = "1", id: Int = 7): IO[Unit] =
      val bytes = s"""{"jsonrpc":"2.0","id":$id,"result":$result}""".getBytes("UTF-8")
      val ctx   = Fixtures.idContextOf(bytes, RequestID.Num(id))
      cache.put(key, bytes, RequestID.Num(id), (ctx.from, ctx.to), None)

  test("a response goes to every policy that matches, each with its own ttl") {
    for
      a <- stub()
      b <- stub()
      cache = CachePolicies(List(Policy(a, policy(ttl = 1.second)), Policy(b, policy("eth_.*", 0.seconds))))
      _     <- cache.store(key("eth_call"))
      _     <- cache.store(key("getSlot"))
      aTtls <- a.ttls.get
      bTtls <- b.ttls.get
    yield
      assertEquals(aTtls, List(Some(1.second), Some(1.second)))
      assertEquals(bTtls, List(None)) // ttl 0 = no expiry
  }

  test("a read asks each connector once, in policy order, and only for the keys still missing") {
    val (k1, k2, other) = (key("eth_a"), key("eth_b"), key("getSlot"))
    for
      a <- stub()
      b <- stub()
      cache = CachePolicies(
        List(Policy(a, policy("eth_a")), Policy(b, policy("eth_.*")), Policy(a, policy("eth_b")))
      )
      _      <- CachePolicies(List(Policy(a, policy()))).store(k1)
      _      <- CachePolicies(List(Policy(b, policy()))).store(k2)
      found  <- cache.getAll(List(k1, k2, other))
      aReads <- a.reads.get
      bReads <- b.reads.get
      _      <- cache.getAll(List(k1))
      bAfter <- b.reads.get
    yield
      assertEquals(found.keySet, Set(k1, k2))
      assertEquals(aReads, List(List(k1, k2)))
      assertEquals(bReads, List(List(k2)))
      assertEquals(bAfter, bReads) // everything was found in the first connector
  }

  test("a connector that fails is a miss, and does not stop the others") {
    val k = key("eth_call")
    for
      down <- stub(failure = Some(RuntimeException("down")))
      up   <- stub()
      cache = CachePolicies(List(Policy(down, policy()), Policy(up, policy())))
      _     <- cache.store(k)
      found <- cache.getAll(List(k))
    yield assertEquals(found.keySet, Set(k))
  }

  test("appliesTo limits a policy to reads or writes") {
    val k = key("eth_call")
    for
      c <- stub()
      getOnly = CachePolicies(List(Policy(c, policy().copy(appliesTo = CacheAppliesTo.Get))))
      setOnly = CachePolicies(List(Policy(c, policy().copy(appliesTo = CacheAppliesTo.Set))))
      _        <- getOnly.store(k)
      afterGet <- c.entries.get
      _        <- setOnly.store(k)
      afterSet <- c.entries.get
      setReads <- setOnly.getAll(List(k))
      getReads <- getOnly.getAll(List(k))
    yield
      assertEquals(afterGet.keySet, Set.empty[Key])
      assertEquals(afterSet.keySet, Set(k))
      assertEquals(setReads.keySet, Set.empty[Key])
      assertEquals(getReads.keySet, Set(k))
      assert(!getOnly.mayStore(k))
      assert(setOnly.mayStore(k))
  }

  test("params patterns are positional, and named params count as missing") {
    val latest = policy().copy(params = List(ParamPattern.Text(RegexPattern("latest"))))
    val absent = policy().copy(params = List(ParamPattern.Text(RegexPattern(""))))
    val named  = Key("cache", "m", Some(Json.obj("block" := "latest")))
    for c <- stub()
    yield
      assert(Policy(c, latest).matches(key("m", "latest".asJson, true.asJson)))
      assert(!Policy(c, latest).matches(key("m", "0x1".asJson, "latest".asJson)))
      assert(!Policy(c, latest).matches(named))
      assert(Policy(c, absent).matches(named))
      assert(Policy(c, absent).matches(Key("cache", "m", None)))
  }

  test("a policy matches when one of its regexes matches the whole method name") {
    val desc = policy().copy(methods = List("eth_get.*", "net_version").map(RegexPattern(_)))
    for c <- stub()
    yield
      val matched = List("eth_getLogs", "net_version", "net_versions", "x_eth_getLogs", "eth_call")
        .filter(method => Policy(c, desc).matches(key(method)))
      assertEquals(matched, List("eth_getLogs", "net_version"))
  }

  test("empty chooses what happens to empty results") {
    val results   = List("[]", "{}", "\"\"", " [ ] ", "[1]", "{\"a\":1}", "\"0x\"", "\"0x0\"", "0", "false")
    val emptyOnes = results.take(4).toSet
    def stored(mode: CacheEmptyMode): IO[Set[String]] =
      results
        .filterA { result =>
          stub().flatMap { c =>
            CachePolicies(List(Policy(c, policy().copy(empty = mode)))).store(key("m"), result) *>
              c.entries.get.map(_.nonEmpty)
          }
        }
        .map(_.toSet)
    for
      ignore <- stored(CacheEmptyMode.Ignore)
      allow  <- stored(CacheEmptyMode.Allow)
      only   <- stored(CacheEmptyMode.Only)
    yield
      assertEquals(ignore, results.toSet -- emptyOnes)
      assertEquals(allow, results.toSet)
      assertEquals(only, emptyOnes)
  }

  test("a long id does not hide an empty result") {
    val text  = "x" * 1000
    val id    = RequestID.Txt(text)
    val bytes = s"""{"id":"$text","result":[]}""".getBytes("UTF-8")
    val ctx   = Fixtures.idContextOf(bytes, id)
    for
      c      <- stub()
      _      <- CachePolicies(List(Policy(c, policy()))).put(key("m"), bytes, id, (ctx.from, ctx.to), None)
      stored <- c.entries.get
    yield assertEquals(stored.keySet, Set.empty[Key])
  }

  test("minItemSize and maxItemSize are inclusive") {
    val size = """{"jsonrpc":"2.0","id":7,"result":1}""".length.toLong
    def stored(min: Option[Long], max: Option[Long]): IO[Boolean] =
      stub().flatMap { c =>
        val desc = policy().copy(minItemSize = min.map(ByteSize(_)), maxItemSize = max.map(ByteSize(_)))
        CachePolicies(List(Policy(c, desc))).store(key("m")) *> c.entries.get.map(_.nonEmpty)
      }
    for
      exact <- stored(Some(size), Some(size))
      small <- stored(Some(size + 1), None)
      large <- stored(None, Some(size - 1))
    yield assertEquals((exact, small, large), (true, false, false))
  }

  test("maxBytes is the largest connector in use, or the default without policies") {
    for
      a <- stub(maxBytes = 10L)
      b <- stub(maxBytes = 20L)
    yield
      assertEquals(CachePolicies(List(Policy(a, policy()), Policy(b, policy()))).maxBytes, 20L)
      assertEquals(CachePolicies(Nil).maxBytes, 64L * 1024L * 1024L)
  }

  test("of builds one store per connector, and an entry without ttl stays") {
    val desc = CacheDesc(
      connectors = List(CacheConnectorDesc(CacheDriver.Memory)),
      policies = List(CachePolicyDesc(connector = "cache-memory", methods = List(RegexPattern("eth_.*"))))
    )
    CachePolicies.of(desc).use { cache =>
      for
        _     <- cache.store(key("eth_chainId"))
        _     <- cache.store(key("getSlot"))
        found <- cache.getAll(List(key("eth_chainId"), key("getSlot")))
      yield assertEquals(found.keySet, Set(key("eth_chainId")))
    }
  }
}
