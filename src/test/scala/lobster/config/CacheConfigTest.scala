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
    assertEquals(cacheOf(""), CacheDesc())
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

  private def postgres(fields: String, network: String = "network = \"evm:1\""): String =
    s"""[cache]
       |$network
       |[[cache.connectors]]
       |id = "store"
       |driver = "postgresql"
       |$fields
       |""".stripMargin

  private val uri = "postgresql://erpc-eth@intnodes-rw.ns.svc:5432/erpc-eth?sslmode=require"

  test("a postgresql connector has the defaults of eRPC") {
    val cache = cacheOf(postgres(s"""postgresql = { connectionUri = "$uri" }"""))
    assertEquals(cache.network, Some("evm:1"))
    assertEquals(
      cache.connectors.flatMap(_.postgresql),
      List(
        PostgresqlConnectorDesc(
          PostgresUri(
            "jdbc:postgresql://intnodes-rw.ns.svc:5432/erpc-eth?sslmode=require",
            Some("erpc-eth"),
            None
          ),
          "lobster_cache",
          4,
          32,
          5.seconds,
          1.second,
          2.seconds,
          skipSchemaSetup = false
        )
      )
    )
  }

  test("a connection URI gives JDBC a URL without credentials") {
    assertEquals(
      PostgresUri.parse("postgres://us%40er:p%3Aw+%2F@h1:5432,h2/db"),
      Right(PostgresUri("jdbc:postgresql://h1:5432,h2/db", Some("us@er"), Some("p:w+/")))
    )
    assertEquals(PostgresUri.parse("postgresql://h/db"), Right(PostgresUri("jdbc:postgresql://h/db", None, None)))
  }

  test("a password never shows in an error or in the text of the configuration") {
    List("mysql://u:s3cret@h/db", "postgresql://u:s3cret@h", "postgresql://u:s3cret%zz@h/db").foreach { bad =>
      val err = error(config(postgres(s"""postgresql = { connectionUri = "$bad" }""")))
      assert(err.contains("connectionUri") && !err.contains("s3cret"), err)
    }
    assert(!PostgresUri.parse("postgresql://u:s3cret@h/db").toString.contains("s3cret"))
  }

  test("a postgresql connector needs its table, a network, a safe table name and connections") {
    val pg = s"""postgresql = { connectionUri = "$uri" }"""
    assert(error(config(postgres(""))).contains("store"))
    assert(error(config(postgres(pg, network = ""))).contains("network"))
    List("table = \"a; drop\"", "table = \"public.t\"", "maxConns = 0", "minConns = -1").foreach { field =>
      assert(parse(config(postgres(pg.replace(" }", s", $field }")))).isLeft, field)
    }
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
