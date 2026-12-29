// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import lobster.config.parse
import lobster.desc.*

class AuthTokenParsingTest extends munit.FunSuite:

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

  test("'Bearer ${VAR}' takes the token from the environment") {
    val obtained = backend(
      """{ type = "HttpEndpoint", name = "api", uri = "https://api.example.com", authToken = "Bearer ${API_TOKEN}" }""",
      Map("API_TOKEN" -> "s3cr3t-token")
    )
    assertEquals(
      obtained,
      Right(RemoteDesc.HttpEndpoint(name = "api", uri = "https://api.example.com", authToken = "Bearer s3cr3t-token"))
    )
  }

  test("a WsEndpoint accepts 'Bearer <token>'") {
    val obtained =
      backend("""{ type = "WsEndpoint", name = "ws", uri = "wss://api.example.com", authToken = "Bearer tok" }""")
    assertEquals(
      obtained,
      Right(RemoteDesc.WsEndpoint(name = "ws", uri = "wss://api.example.com", authToken = "Bearer tok"))
    )
  }

  test("'Basic ${VAR}' takes the base64 credentials from the environment") {
    val obtained = backend(
      """{ type = "HttpEndpoint", name = "n", uri = "http://node:8545", authToken = "Basic ${RPC_BASIC_AUTH}" }""",
      Map("RPC_BASIC_AUTH" -> "dXNlcjpwYXNz")
    )
    assert(obtained.isRight, s"expected a valid config, got: $obtained")
  }

  test("an authToken without a scheme is rejected") {
    val obtained = backend(
      """{ type = "HttpEndpoint", name = "n", uri = "http://node:8545", authToken = "${RPC_BASIC_AUTH}" }""",
      Map("RPC_BASIC_AUTH" -> "dXNlcjpwYXNz")
    )
    assert(obtained.isLeft, s"expected an error, got: $obtained")
  }

  test("'Bearer ${VAR}' with an empty variable is rejected") {
    val obtained = backend(
      """{ type = "HttpEndpoint", name = "api", uri = "http://node:8545", authToken = "Bearer ${API_TOKEN}" }""",
      Map("API_TOKEN" -> "")
    )
    assert(obtained.isLeft, s"expected an error, got: $obtained")
  }

  test("a WsEndpoint with a scheme but no credentials is rejected") {
    val obtained = backend("""{ type = "WsEndpoint", name = "ws", uri = "ws://node:8546", authToken = "Bearer " }""")
    assert(obtained.isLeft, s"expected an error, got: $obtained")
  }
