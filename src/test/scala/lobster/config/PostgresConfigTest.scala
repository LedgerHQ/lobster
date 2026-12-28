// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import lobster.desc.*
import scala.concurrent.duration.*

class PostgresConfigTest extends munit.FunSuite {

  private val uri = "postgresql://lobster@db.example.com:5432/cache?sslmode=require"

  private val fields = Map(
    "connectionUri" -> s"\"$uri\"",
    "network"       -> "\"evm:1\"",
    "table"         -> "\"lobster_cache\"",
    "maxConns"      -> "32",
    "maxBytes"      -> "1000000000",
    "getTimeout"    -> "\"1s\"",
    "setTimeout"    -> "\"2s\""
  )

  private def config(fields: Map[String, String] = fields, store: String = "\"db\""): String =
    s"""[remote.backends]
       |node   = { type = "HttpEndpoint", name = "node", uri = "http://node:8545" }
       |db     = { type = "Postgresql", name = "db", ${fields.map((k, v) => s"$k = $v").mkString(", ")} }
       |cached = { type = "Cache", name = "cached", remote = "node", ttl = "1h", store = $store }
       |
       |[remote.frontends]
       |"/" = { httpPath = "/", remote = "cached" }
       |""".stripMargin

  private def error(toml: String): String =
    parse(toml).fold(_.toString, _ => fail("Expected the configuration to be rejected"))

  test("a Cache names its store like any other remote") {
    val topology = parse(config()).fold(err => fail(err.toString), _.remote)
    assertEquals(
      topology.backends("cached"),
      RemoteDesc.Cache(RemoteDesc.Ref("node"), 1.hour, "cached", Some(RemoteDesc.Ref("db")))
    )
    assertEquals(
      topology.backends("db"),
      RemoteDesc.Postgresql(
        "db",
        PostgresUri("jdbc:postgresql://db.example.com:5432/cache?sslmode=require", Some("lobster"), None),
        "evm:1",
        "lobster_cache",
        32,
        1000000000L,
        1.second,
        2.seconds
      )
    )
  }

  test("a store can be declared inside the Cache, behind another block") {
    val topology = parse(config(store = "{ type = \"OutlierDetection\", remote = \"db\" }"))
      .fold(err => fail(err.toString), _.remote)
    topology.backends("cached") match
      case cache: RemoteDesc.Cache =>
        assertEquals(cache.store, Some(RemoteDesc.OutlierDetection(RemoteDesc.Ref("db"))))
      case other => fail(other.toString)
  }

  test("every field of Postgresql is required") {
    fields.keys.foreach(field => assert(error(config(fields - field)).contains(field), field))
  }

  test("Postgresql needs a network, a safe table name, connections and a size") {
    List("network" -> "\"\"", "table" -> "\"a; drop\"", "table" -> "\"public.t\"", "maxConns" -> "0", "maxBytes" -> "0")
      .foreach((field, value) => assert(error(config(fields + (field -> value))).contains(field), field))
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
        val err = error(config(fields + ("connectionUri" -> s"\"$bad\"")))
        assert(err.contains("connectionUri") && !err.contains("s3cret"), err)
      }
    assert(!PostgresUri.parse("postgresql://u:s3cret@h/db").toString.contains("s3cret"))
  }
}
