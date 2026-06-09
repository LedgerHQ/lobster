// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import lobster.config.ConfigError
import lobster.config.parse

class EnvironmentVariableTest extends munit.FunSuite:

  test("Environment variable resolution: success with single variable") {
    val toml =
      """
        |host = "${HOST}"
        |port = 8082
        |
        |[remote.backends]
        |node = { type = "HttpEndpoint", name = "test", uri = "http://localhost:8545" }
        |
        |[remote.frontends]
        |"/" = { httpPath = "/", remote = "node" }
      """.stripMargin

    val env = Map("HOST" -> "192.168.1.100")

    val result = parse(toml, env)

    assert(result.isRight, s"Expected successful parsing but got: $result")
  }

  test("Environment variable resolution: success with multiple variables") {
    val toml =
      """
        |host = "${HOST}"
        |port = ${PORT}
        |adminHost = "${ADMIN_HOST}"
        |adminPort = ${ADMIN_PORT}
        |
        |[remote.backends]
        |node = { type = "HttpEndpoint", name = "test", uri = "${BACKEND_URL}" }
        |
        |[remote.frontends]
        |"/" = { httpPath = "/", remote = "node" }
      """.stripMargin

    val env = Map(
      "HOST"        -> "127.0.0.1",
      "PORT"        -> "9090",
      "ADMIN_HOST"  -> "0.0.0.0",
      "ADMIN_PORT"  -> "19090",
      "BACKEND_URL" -> "http://backend:8545"
    )

    val result = parse(toml, env)

    assert(result.isRight, s"Expected successful parsing but got: $result")
  }

  test("Environment variable resolution: error with single missing variable") {
    val toml =
      """
        |host = "${MISSING_HOST}"
        |port = 8082
        |
        |[remote.backends]
        |node = { type = "HttpEndpoint", name = "test", uri = "http://localhost:8545" }
        |
        |[remote.frontends]
        |"/" = { httpPath = "/", remote = "node" }
      """.stripMargin

    val env = Map.empty[String, String]

    val result = parse(toml, env)

    assert(result.isLeft, "Expected parsing to fail due to missing environment variable")
    result.left.toOption.get match
      case ConfigError.MissingVariables(vars) =>
        assertEquals(vars, List("MISSING_HOST"))
      case other =>
        fail(s"Expected MissingVariables error but got: $other")
  }

  test("Environment variable resolution: error with multiple missing variables") {
    val toml =
      """
        |host = "${MISSING_HOST}"
        |port = ${MISSING_PORT}
        |adminHost = "${MISSING_ADMIN_HOST}"
        |
        |[remote.backends]
        |node = { type = "HttpEndpoint", name = "test", uri = "${MISSING_BACKEND_URL}" }
        |
        |[remote.frontends]
        |"/" = { httpPath = "/", remote = "node" }
      """.stripMargin

    val env = Map.empty[String, String]

    val result = parse(toml, env)

    assert(result.isLeft, "Expected parsing to fail due to missing environment variables")
    result.left.toOption.get match
      case ConfigError.MissingVariables(vars) =>
        // The order might vary, so check that all expected variables are present
        val expectedVars = Set("MISSING_HOST", "MISSING_PORT", "MISSING_ADMIN_HOST", "MISSING_BACKEND_URL")
        assertEquals(vars.toSet, expectedVars)
      case other =>
        fail(s"Expected MissingVariables error but got: $other")
  }

  test("Environment variable resolution: mixed success and error") {
    val toml =
      """
        |host = "${VALID_HOST}"
        |port = ${MISSING_PORT}
        |
        |[remote.backends]
        |node = { type = "HttpEndpoint", name = "test", uri = "http://localhost:8545" }
        |
        |[remote.frontends]
        |"/" = { httpPath = "/", remote = "node" }
      """.stripMargin

    val env = Map("VALID_HOST" -> "127.0.0.1")

    val result = parse(toml, env)

    assert(result.isLeft, "Expected parsing to fail due to missing environment variable")
    result.left.toOption.get match
      case ConfigError.MissingVariables(vars) =>
        assertEquals(vars, List("MISSING_PORT"))
      case other =>
        fail(s"Expected MissingVariables error but got: $other")
  }
