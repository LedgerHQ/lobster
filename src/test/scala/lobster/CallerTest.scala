// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import io.circe.Json
import java.util.UUID
import lobster.Fixtures.*
import lobster.remotes.Instrumented
import lobster.remotes.Layer
import munit.CatsEffectSuite
import org.http4s.Header
import org.http4s.Headers
import org.typelevel.ci.*

class CallerTest extends CatsEffectSuite {

  // ---- User-Agent normalization (BACK-12542) --------------------------------

  test("known clients map to their lower-cased product token") {
    assertEquals(UserAgent.client(Some("LedgerWallet/4.22.0-nightly.20260923143315")), "ledgerwallet")
    assertEquals(UserAgent.client(Some("LedgerLive/2.80.0 (darwin)")), "ledgerlive")
    assertEquals(UserAgent.client(Some("node")), "node")
    assertEquals(UserAgent.client(Some("curl/8.4.0")), "curl")
    assertEquals(UserAgent.client(Some("okhttp/4.12.0")), "okhttp")
  }

  test("a client is found even when it is not the leading token") {
    assertEquals(UserAgent.client(Some("Python/3.11 aiohttp/3.9.1")), "aiohttp")
    assertEquals(UserAgent.client(Some("Mozilla/5.0 (iPhone) AppleWebKit/605.1.15 LedgerLive/3.50.0")), "ledgerlive")
  }

  test("specific names win over generic ones") {
    assertEquals(UserAgent.client(Some("Java-http-client/17.0.8")), "java-http-client")
    assertEquals(UserAgent.client(Some("node-fetch/1.0 (+https://github.com/bitinn/node-fetch)")), "node-fetch")
  }

  test("browsers collapse to one value") {
    assertEquals(UserAgent.client(Some("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)")), UserAgent.Browser)
  }

  test("unlisted clients collapse to other, so the attribute stays bounded") {
    assertEquals(UserAgent.client(Some("my-random-bot/1.0")), UserAgent.Other)
    assertEquals(UserAgent.client(Some(UUID.randomUUID.toString)), UserAgent.Other)
  }

  test("absent or blank User-Agent is unknown") {
    assertEquals(UserAgent.client(None), UserAgent.Unknown)
    assertEquals(UserAgent.client(Some("   ")), UserAgent.Unknown)
  }

  // ---- log fields -----------------------------------------------------------

  test("log fields carry the raw User-Agent and the client") {
    val caller = Caller.fromHeaders(Headers(Header.Raw(ci"User-Agent", "LedgerWallet/4.22.0")))
    val fields = caller.logFields.toMap
    assertEquals(fields("http.useragent"), Json.fromString("LedgerWallet/4.22.0"))
    assertEquals(fields("user_agent.name"), Json.fromString("ledgerwallet"))
  }

  test("absent User-Agent is logged as unknown") {
    val fields = Caller.fromHeaders(Headers.empty).logFields.toMap
    assertEquals(fields("user_agent.name"), Json.fromString("unknown"))
  }

  // ---- metric attribute -----------------------------------------------------

  test("only the incoming request counter carries the normalized client") {
    val caller = Caller(Some("LedgerWallet/4.22.0-nightly.20260923143315"))
    val req    = RPCRequest(RequestBody.single(mkJrpcRequest("eth_call")), caller = caller)

    MetricsProbe
      .collect { meter =>
        Instruments.init(meter).flatMap { instruments =>
          Instrumented("node", Layer.Frontend, instruments, RemoteMock(1, healthy = true))(req).compile.drain
        }
      }
      .map { metrics =>
        val requests = MetricsProbe.counterPoints(metrics, "lobster_remote_request_number")
        val incoming = MetricsProbe.counterPoints(metrics, "lobster_incoming_request_number")
        assertEquals(incoming.map(_.attributes("user_agent.name")), List("ledgerwallet"))
        assertEquals(requests.map(_.attributes.contains("user_agent.name")), List(false))
      }
  }

  test("rejected oversized batches carry the normalized client") {
    val caller = Caller(Some("node"))
    val body   = RequestBody.single(mkJrpcRequest("eth_call"))

    MetricsProbe
      .collect(meter => OversizedBatchInstruments.init(meter).flatMap(_.recordRejected(body, caller)))
      .map { metrics =>
        val points = MetricsProbe.counterPoints(metrics, "lobster_incoming_batch_rejected_number")
        assertEquals(points.map(_.attributes("user_agent.name")), List("node"))
      }
  }
}
