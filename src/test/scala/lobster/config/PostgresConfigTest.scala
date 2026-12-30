// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import lobster.desc.PostgresUri
import lobster.desc.RemoteDesc
import lobster.desc.StoreStrategyDesc

class PostgresConfigTest extends munit.FunSuite:
  private val fields = Map(
    "connectionUri" -> "'postgresql://lobster@db.example.com/cache?sslmode=require'",
    "table"         -> "'Cache'",
    "network"       -> "'evm:1'",
    "maxConns"      -> "8",
    "readTimeout"   -> "'300ms'",
    "writeTimeout"  -> "'2s'"
  )

  private def config(values: Map[String, String] = fields): String =
    s"""[remote.backends]
       |node = {type = "HttpEndpoint", name = "node", uri = "http://node:8545"}
       |cached = {type = "Cache", name = "blocks", store = "db", remote = "node", ttl = "60s"}
       |[remote.backends.db]
       |type = "Store"
       |name = "shared"
       |[remote.backends.db.strategy]
       |type = "Postgresql"
       |${values.map((k, v) => s"$k = $v").mkString("\n")}
       |[remote.frontends]
       |"/" = {httpPath = "/", remote = "cached"}
       |""".stripMargin

  test("Postgresql is a Store strategy and requires all six settings") {
    val decoded = parse(config())
    assert(decoded.isRight, decoded.toString)
    fields.keys.foreach { k => assert(parse(config(fields - k)).left.exists(_.toString.contains(k)), k) }
  }

  test("reject invalid identifiers, budgets and deadlines") {
    List(
      "network"      -> "''",
      "table"        -> "'a;b'",
      "table"        -> "'schema.t'",
      "table"        -> ("'" + "x" * 64 + "'"),
      "maxConns"     -> "0",
      "readTimeout"  -> "'0s'",
      "writeTimeout" -> "'-1s'"
    ).foreach { (field, invalid) =>
      assert(parse(config(fields.updated(field, invalid))).left.exists(_.toString.contains(field)), field)
    }
  }

  test("URI credentials and replacement characters stay out of the rendered configuration") {
    val input  = config(fields.updated("connectionUri", "'${DATABASE_URI}'"))
    val result = parse(input, Map("DATABASE_URI" -> "postgresql://user:p$1+%2F@db/cache"))
    assert(result.isRight)
    assert(!result.toString.contains("p$1"))
    val password = result.toOption
      .flatMap(_.remote.backends.get("db"))
      .collect { case RemoteDesc.Store("shared", pg: StoreStrategyDesc.Postgresql) =>
        pg.connectionUri.password
      }
      .flatten
    assertEquals(password, Some("p$1+/"))
  }

  test("separate credentials from the JDBC URL and preserve host lists and TLS options") {
    val uri = PostgresUri.parse("postgres://us%40er:p%3Aw+%2F@h1:5432,h2/db?sslmode=require").fold(fail(_), identity)
    assertEquals(uri.jdbcUrl, "jdbc:postgresql://h1:5432,h2/db?sslmode=require")
    assertEquals(uri.user, Some("us@er"))
    assertEquals(uri.password, Some("p:w+/"))
    val query =
      PostgresUri.parse("postgresql://db/cache?password=a%2Bb&sslpassword=secret&user=u").fold(fail(_), identity)
    assertEquals(query.jdbcUrl, "jdbc:postgresql://db/cache")
    assertEquals(query.dataSource.getPassword, "a+b")
    assertEquals(query.dataSource.getUser, "u")
    assertEquals(query.dataSource.getSslPassword, "secret")
  }

  test("invalid URI errors omit credentials") {
    List("postgresql://db:bad/cache?password=secret", "postgresql://u:secret%zz@db/cache", "mysql://u:secret@db/cache")
      .foreach { uri =>
        val result = parse(config(fields.updated("connectionUri", s"'$uri'")))
        assert(result.left.exists(e => e.toString.contains("connectionUri") && !e.toString.contains("secret")))
      }
  }
