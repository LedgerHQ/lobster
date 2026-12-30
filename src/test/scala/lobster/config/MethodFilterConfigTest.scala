// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import lobster.MethodFilterMode
import lobster.desc.*

class MethodFilterConfigTest extends munit.FunSuite {

  private def config(filter: String): String =
    s"""[remote.backends]
       |node     = { type = "HttpEndpoint", name = "node", uri = "http://node:8545" }
       |filtered = $filter
       |
       |[remote.frontends]
       |"/" = { httpPath = "/", wsPath = "/ws", remote = "filtered" }
       |""".stripMargin

  test("a MethodFilter is read with its mode and patterns") {
    parse(
      config(
        """{ type = "MethodFilter", name = "public", mode = "Deny", methods = ["debug_.*", "admin_.*"], remote = "node" }"""
      )
    ) match
      case Right(desc) =>
        assertEquals(
          desc.remote.backends("filtered"),
          RemoteDesc.MethodFilter("public", RemoteDesc.Ref("node"), MethodFilterMode.Deny, List("debug_.*", "admin_.*"))
        )
      case Left(err) => fail(s"expected a valid config, got $err")
  }

  test("an invalid pattern is rejected at load") {
    assert(
      parse(
        config("""{ type = "MethodFilter", name = "public", mode = "Allow", methods = ["eth_("], remote = "node" }""")
      ).isLeft
    )
  }

  test("an unknown mode is rejected at load") {
    assert(
      parse(
        config("""{ type = "MethodFilter", name = "public", mode = "allow", methods = ["eth_.*"], remote = "node" }""")
      ).isLeft
    )
  }
}
