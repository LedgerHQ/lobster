// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import lobster.desc.UserAgentDesc

class LobsterDescParsingTest extends munit.FunSuite {

  private def config(maxIncomingBatchSize: Option[Int], extra: String = ""): String =
    s"""host = "0.0.0.0"
       |port = 8082
       |${maxIncomingBatchSize.fold("")(v => s"maxIncomingBatchSize = $v")}
       |$extra
       |
       |[remote.backends]
       |node = { type = "HttpEndpoint", name = "node", uri = "http://node:8545" }
       |
       |[remote.frontends]
       |"/" = { httpPath = "/", remote = "node" }
       |""".stripMargin

  test("maxIncomingBatchSize defaults to 100 when omitted") {
    parse(config(None)) match
      case Right(desc) => assertEquals(desc.maxIncomingBatchSize, 100)
      case Left(err)   => fail(s"expected a valid config, got $err")
  }

  test("maxIncomingBatchSize is read from config when set") {
    parse(config(Some(250))) match
      case Right(desc) => assertEquals(desc.maxIncomingBatchSize, 250)
      case Left(err)   => fail(s"expected a valid config, got $err")
  }

  test("maxIncomingBatchSize rejects a non-positive value") {
    assert(parse(config(Some(0))).isLeft, "maxIncomingBatchSize <= 0 must be rejected")
  }

  test("userAgents is empty when omitted, and read in order when set") {
    assertEquals(parse(config(None)).map(_.userAgents), Right(Nil))
    val agents =
      """userAgents = [{ name = "my.bot-1", pattern = "(?i)mybot" }, { name = "explorer", pattern = "^explorer/" }]"""
    assertEquals(
      parse(config(None, agents)).map(_.userAgents),
      Right(List(UserAgentDesc("my.bot-1", "(?i)mybot"), UserAgentDesc("explorer", "^explorer/")))
    )
  }

  test("userAgents rejects an invalid pattern, an invalid name, and a reserved name") {
    assert(parse(config(None, """userAgents = [{ name = "explorer", pattern = "(" }]""")).isLeft)
    assert(parse(config(None, """userAgents = [{ name = "My Bot", pattern = "^explorer/" }]""")).isLeft)
    assert(parse(config(None, """userAgents = [{ name = "other", pattern = "^explorer/" }]""")).isLeft)
    assert(parse(config(None, """userAgents = [{ name = "unknown", pattern = "^explorer/" }]""")).isLeft)
  }

  test("tempFfPreserveRequestIdType defaults to true and can be toggled in config") {
    assertEquals(parse(config(None)).map(_.tempFfPreserveRequestIdType), Right(true))
    assertEquals(
      parse(config(None, "tempFfPreserveRequestIdType = false")).map(_.tempFfPreserveRequestIdType),
      Right(false)
    )
    assertEquals(
      parse(config(None, "tempFfPreserveRequestIdType = true")).map(_.tempFfPreserveRequestIdType),
      Right(true)
    )
  }
}
