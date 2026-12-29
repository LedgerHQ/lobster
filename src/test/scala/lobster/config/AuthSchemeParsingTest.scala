// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import lobster.config.parse
import lobster.desc.*

class AuthSchemeParsingTest extends munit.FunSuite:

  private def config(backend: String): String =
    s"""
       |[remote.backends]
       |node = $backend
       |
       |[remote.frontends]
       |"/" = { httpPath = "/", remote = "node" }
    """.stripMargin

  private def backend(toml: String, env: Map[String, String] = Map.empty): Either[ConfigError, RemoteDesc] =
    parse(config(toml), env).map(_.remote.backends("node"))

  test("authScheme Bearer reads authToken from an environment variable") {
    val obtained = backend(
      """{ type = "HttpEndpoint", name = "api", uri = "https://api.example.com", authScheme = "Bearer", authToken = "${API_TOKEN}" }""",
      Map("API_TOKEN" -> "s3cr3t-token")
    )
    assertEquals(
      obtained,
      Right(
        RemoteDesc.HttpEndpoint(
          name = "api",
          uri = "https://api.example.com",
          authToken = "s3cr3t-token",
          authScheme = AuthSchemeDesc.Bearer
        )
      )
    )
  }

  test("authScheme Bearer on a WsEndpoint") {
    val obtained = backend(
      """{ type = "WsEndpoint", name = "ws", uri = "wss://api.example.com", authScheme = "Bearer", authToken = "tok" }"""
    )
    assertEquals(
      obtained,
      Right(
        RemoteDesc.WsEndpoint(
          name = "ws",
          uri = "wss://api.example.com",
          authToken = "tok",
          authScheme = AuthSchemeDesc.Bearer
        )
      )
    )
  }

  test("authScheme defaults to Basic") {
    val obtained =
      backend("""{ type = "HttpEndpoint", name = "api", uri = "http://node:8545", authToken = "dXNlcjpwYXNz" }""")
    assertEquals(
      obtained.map { case e: RemoteDesc.HttpEndpoint => e.authScheme; case other => other },
      Right(AuthSchemeDesc.Basic)
    )
  }

  test("an unknown authScheme is rejected") {
    val obtained = backend(
      """{ type = "HttpEndpoint", name = "api", uri = "http://node:8545", authScheme = "Digest", authToken = "x" }"""
    )
    assert(obtained.isLeft, s"expected an error, got: $obtained")
  }

  test("authScheme Bearer without authToken is rejected") {
    val withoutToken =
      backend("""{ type = "HttpEndpoint", name = "api", uri = "http://node:8545", authScheme = "Bearer" }""")
    assert(withoutToken.isLeft, s"expected an error, got: $withoutToken")
    val emptyEnv = backend(
      """{ type = "WsEndpoint", name = "ws", uri = "ws://node:8546", authScheme = "Bearer", authToken = "${API_TOKEN}" }""",
      Map("API_TOKEN" -> "")
    )
    assert(emptyEnv.isLeft, s"expected an error, got: $emptyEnv")
  }

  test("a Bearer authToken with whitespace is rejected") {
    val obtained = backend(
      """{ type = "HttpEndpoint", name = "api", uri = "http://node:8545", authScheme = "Bearer", authToken = "${API_TOKEN}" }""",
      Map("API_TOKEN" -> "tok en")
    )
    assert(obtained.isLeft, s"expected an error, got: $obtained")
  }
