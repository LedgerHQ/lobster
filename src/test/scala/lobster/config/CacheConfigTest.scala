// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import lobster.desc.*
import scala.concurrent.duration.*

class CacheConfigTest extends munit.FunSuite {

  private def config(cache: String, cacheRemote: String = ""): String =
    s"""$cache
       |[remote.backends]
       |node   = { type = "HttpEndpoint", name = "node", uri = "http://node:8545" }
       |cached = { type = "Cache", name = "cached", remote = "node"$cacheRemote }
       |
       |[remote.frontends]
       |"/" = { httpPath = "/", remote = "cached" }
       |""".stripMargin

  private def cacheOf(toml: String): CacheDesc =
    parse(config(toml)).fold(err => fail(err.toString), _.cache)

  private def error(toml: String): String =
    parse(toml).fold(_.toString, _ => fail("Expected the configuration to be rejected"))

  private val memory = "[[cache.connectors]]\ndriver = \"memory\"\n"

  test("without a [cache] section, nothing is stored") {
    assertEquals(cacheOf(""), CacheDesc(Nil, Nil))
  }

  test("a connector and a policy only need driver and connector") {
    val cache = cacheOf(memory + "[[cache.policies]]\nconnector = \"cache-memory\"\n")
    assertEquals(cache.connectors.map(_.connectorId), List("cache-memory"))
    assertEquals(cache.connectors.map(_.memory.maxTotalSize.bytes), List(64L * 1024 * 1024))
    assertEquals(
      cache.policies,
      List(
        CachePolicyDesc(
          "cache-memory",
          MatchPattern.Any,
          Nil,
          CacheEmptyMode.Ignore,
          CacheAppliesTo.Both,
          None,
          None,
          Duration.Zero
        )
      )
    )
  }

  test("all the fields are read") {
    val cache = cacheOf(
      """[[cache.connectors]]
        |id = "mem"
        |driver = "memory"
        |memory = { maxTotalSize = "256MB" }
        |
        |[[cache.policies]]
        |connector = "mem"
        |method = "eth_call | eth_getLogs"
        |params = [{ to = "0xa*" }, ["latest"], true, 5]
        |empty = "allow"
        |appliesTo = "set"
        |minItemSize = "1KB"
        |maxItemSize = "1MB"
        |ttl = "10s"
        |""".stripMargin
    )
    def glob(parts: String*) = MatchPattern.Glob(parts.toList)
    assertEquals(
      cache,
      CacheDesc(
        List(CacheConnectorDesc(CacheDriver.Memory, Some("mem"), MemoryConnectorDesc(ByteSize(256L * 1024 * 1024)))),
        List(
          CachePolicyDesc(
            connector = "mem",
            method = MatchPattern.Or(glob("eth_call"), glob("eth_getLogs")),
            params = List(
              ParamPattern.Obj(Map("to" -> ParamPattern.Text(glob("0xa", "")))),
              ParamPattern.Arr(List(ParamPattern.Text(glob("latest")))),
              ParamPattern.Literal("true"),
              ParamPattern.Literal("5")
            ),
            empty = CacheEmptyMode.Allow,
            appliesTo = CacheAppliesTo.Set,
            minItemSize = Some(ByteSize(1024)),
            maxItemSize = Some(ByteSize(1024 * 1024)),
            ttl = 10.seconds
          )
        )
      )
    )
  }

  test("a policy on an unknown connector and a duplicate connector id are rejected") {
    assert(error(config(memory + "[[cache.policies]]\nconnector = \"redis\"\n")).contains("redis"))
    assert(error(config(memory + memory)).contains("cache-memory"))
  }

  test("an unknown driver, a bad pattern and a bad size are rejected") {
    assert(error(config("[[cache.connectors]]\ndriver = \"redis\"\n")).contains("redis"))
    val policy = memory + "[[cache.policies]]\nconnector = \"cache-memory\"\n"
    assert(error(config(policy + "method = \"a &\"\n")).contains("a &"))
    assert(error(config(policy + "maxItemSize = \"big\"\n")).contains("big"))
  }

  test("the removed ttl and maxBytes fields are rejected, not ignored") {
    assert(error(config("", """, ttl = "60s"""")).contains("ttl"))
    assert(error(config("[cache]\nmaxBytes = 1024\n")).contains("maxBytes"))
  }
}
