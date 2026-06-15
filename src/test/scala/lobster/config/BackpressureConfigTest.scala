// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import java.time.LocalTime
import java.time.ZoneId
import lobster.desc.*
import scala.concurrent.duration.*

class BackpressureConfigTest extends munit.FunSuite {

  private def config(refreshBody: String): String =
    s"""host = "0.0.0.0"
       |port = 8082
       |
       |[remote.backends]
       |node = { type = "HttpEndpoint", name = "node", uri = "http://node:8545" }
       |
       |[remote.backends.guarded]
       |type = "Backpressure"
       |name = "guarded"
       |remote = "node"
       |
       |[remote.backends.guarded.strategy]
       |type = "TokenBucket"
       |capacity = 1000
       |
       |[remote.backends.guarded.strategy.refresh]
       |$refreshBody
       |
       |[remote.frontends]
       |"/" = { httpPath = "/", remote = "guarded" }
       |""".stripMargin

  private def tokenBucket(desc: LobsterDesc): BackpressureStrategyDesc.TokenBucket =
    desc.remote.backends("guarded") match
      case RemoteDesc.Backpressure(_, tb: BackpressureStrategyDesc.TokenBucket, _) => tb
      case other => fail(s"expected a Backpressure/TokenBucket backend, got $other")

  test("parses a TokenBucket and defaults time to None and zone to UTC") {
    parse(config("""interval = "5m"""")) match
      case Right(desc) =>
        val tb = tokenBucket(desc)
        assertEquals(tb.capacity, 1000L)
        assertEquals(tb.refresh.interval, 5.minutes)
        assertEquals(tb.refresh.time, None)
        assertEquals(tb.refresh.zone, ZoneId.of("UTC"))
      case Left(err) => fail(s"expected a valid config, got $err")
  }

  test("parses an explicit time-of-day anchor and named zone") {
    parse(config("interval = \"24h\"\ntime = \"00:00:00\"\nzone = \"Europe/Paris\"")) match
      case Right(desc) =>
        val tb = tokenBucket(desc)
        assertEquals(tb.refresh.interval, 24.hours)
        assertEquals(tb.refresh.time, Some(LocalTime.of(0, 0, 0)))
        assertEquals(tb.refresh.zone, ZoneId.of("Europe/Paris"))
      case Left(err) => fail(s"expected a valid config, got $err")
  }

  test("rejects a refresh interval greater than one day") {
    assert(parse(config("""interval = "48h"""")).isLeft, "interval > 1 day must be rejected")
  }
}
