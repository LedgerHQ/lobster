// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import lobster.desc.*
import scala.concurrent.duration.*

class StoreConfigTest extends munit.FunSuite {

  private val uri = "postgresql://lobster@db.example.com:5432/cache?sslmode=require"

  private def config(fields: String = s"""connectionUri = "$uri", network = "evm:1"""", store: String = "db"): String =
    s"""[remote.stores]
       |db = { type = "Postgresql", $fields }
       |
       |[remote.backends]
       |node   = { type = "HttpEndpoint", name = "node", uri = "http://node:8545" }
       |cached = { type = "Cache", name = "cached", remote = "node", ttl = "1h", store = "$store" }
       |
       |[remote.frontends]
       |"/" = { httpPath = "/", remote = "cached" }
       |""".stripMargin

  private def error(toml: String): String =
    parse(toml).fold(_.toString, _ => fail("Expected the configuration to be rejected"))

  test("a Cache names its store, and a store only needs a URI and a network") {
    val topology = parse(config()).fold(err => fail(err.toString), _.remote)
    assertEquals(
      topology.backends("cached"),
      RemoteDesc.Cache(RemoteDesc.Ref("node"), 1.hour, "cached", Some("db"))
    )
    assertEquals(
      topology.stores,
      Map(
        "db" -> StoreDesc.Postgresql(
          PostgresUri("jdbc:postgresql://db.example.com:5432/cache?sslmode=require", Some("lobster"), None),
          "evm:1",
          "lobster_cache",
          4,
          32,
          None,
          5.seconds,
          1.second,
          2.seconds,
          skipSchemaSetup = false
        )
      )
    )
  }

  test("an unknown store is rejected, also in a Cache declared inside another remote") {
    assert(error(config(store = "redis")).contains("redis"))
    val inline =
      """[remote.backends]
        |[remote.frontends."/"]
        |httpPath = "/"
        |remote = { type = "Rewrite", mapping = {}, remote = { type = "Cache", name = "c", ttl = "1s", store = "nope", remote = { type = "Deny" } } }
        |""".stripMargin
    assert(error(inline).contains("nope"))
  }

  test("a store cannot be the target of a remote") {
    val toml = config().replace("remote = \"cached\"", "remote = { type = \"Postgresql\" }")
    assert(error(toml).contains("Postgresql"))
  }

  test("a store needs a network, a safe table name and connections") {
    assert(error(config(s"""connectionUri = "$uri"""")).contains("network"))
    List("network = \"\"", "network = \"evm:1\", table = \"a; drop\"", "network = \"evm:1\", table = \"public.t\"")
      .appendedAll(List("maxConns = 0", "minConns = -1", "maxBytes = 0").map(field => s"network = \"evm:1\", $field"))
      .foreach(fields => assert(parse(config(s"""connectionUri = "$uri", $fields""")).isLeft, fields))
  }

  test("a connection URI gives JDBC a URL without credentials") {
    assertEquals(
      PostgresUri.parse("postgres://us%40er:p%3Aw+%2F@h1:5432,h2/db"),
      Right(PostgresUri("jdbc:postgresql://h1:5432,h2/db", Some("us@er"), Some("p:w+/")))
    )
    assertEquals(PostgresUri.parse("postgresql://h/db"), Right(PostgresUri("jdbc:postgresql://h/db", None, None)))
  }

  test("a password can also be a parameter of the URI") {
    val uri = PostgresUri.parse("postgresql://u@h/db?sslmode=require&password=p%3Aw+")
    assertEquals(uri, Right(PostgresUri("jdbc:postgresql://h/db?sslmode=require", Some("u"), Some("p:w+"))))
    assertEquals(PostgresUri.parse("postgresql://u@h/db?sslpassword=x").map(_.password), Right(None))
  }

  test("a password never shows in an error or in the text of the configuration") {
    List("postgresql://u@h:port/db?password=s3cret", "postgresql://u@h:port/db?sslpassword=s3cret")
      .appendedAll(List("mysql://u:s3cret@h/db", "postgresql://u:s3cret@h", "postgresql://u:s3cret%zz@h/db"))
      .foreach { bad =>
        val err = error(config(s"""connectionUri = "$bad", network = "evm:1""""))
        assert(err.contains("connectionUri") && !err.contains("s3cret"), err)
      }
    assert(!PostgresUri.parse("postgresql://u:s3cret@h/db").toString.contains("s3cret"))
  }
}
