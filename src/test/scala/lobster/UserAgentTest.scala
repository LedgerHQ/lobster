// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import fs2.Stream
import io.circe.Json
import java.util.UUID
import lobster.Fixtures.*
import lobster.desc.UserAgentDesc
import lobster.remotes.Instrumented
import lobster.remotes.Layer
import munit.CatsEffectSuite
import org.http4s.Header
import org.http4s.Headers
import org.http4s.Method
import org.http4s.Request
import org.http4s.implicits.*
import org.typelevel.ci.*

class UserAgentTest extends CatsEffectSuite {

  // ---- User-Agent normalization (BACK-12542) --------------------------------

  private def name(raw: String): String = UserAgent.client(Some(raw)).value

  test("known clients map to their lower-cased product token") {
    assertEquals(name("LedgerWallet/4.22.0-nightly.20260923143315"), "ledgerwallet")
    assertEquals(name("LedgerLive/2.80.0 (darwin)"), "ledgerlive")
    assertEquals(name("node"), "node")
    assertEquals(name("curl/8.4.0"), "curl")
    assertEquals(name("okhttp/4.12.0"), "okhttp")
    assertEquals(name("a4/2.15.3"), "a4")
  }

  test("a client is found even when it is not the leading token") {
    assertEquals(name("Python/3.11 aiohttp/3.9.1"), "aiohttp")
    assertEquals(name("Mozilla/5.0 (iPhone) AppleWebKit/605.1.15 LedgerLive/3.50.0"), "ledgerlive")
  }

  test("specific names win over generic ones") {
    assertEquals(name("Java-http-client/17.0.8"), "java-http-client")
    assertEquals(name("node-fetch/1.0 (+https://github.com/bitinn/node-fetch)"), "node-fetch")
  }

  test("browsers collapse to one value") {
    assertEquals(UserAgent.client(Some("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)")), UserAgent.Browser)
  }

  test("unlisted clients collapse to other, so the attribute stays bounded") {
    assertEquals(UserAgent.client(Some("my-random-bot/1.0")), UserAgent.Other)
    assertEquals(UserAgent.client(Some(UUID.randomUUID.toString)), UserAgent.Other)
  }

  test("a raw string is not a UserAgent, so unbounded values cannot reach a metric") {
    assert(compileErrors("""val ua: lobster.UserAgent = "my-random-bot/1.0"""").contains("Found:"))
  }

  test("absent or blank User-Agent is unknown") {
    assertEquals(UserAgent.client(None), UserAgent.Unknown)
    assertEquals(UserAgent.client(Some("   ")), UserAgent.Unknown)
  }

  // ---- clients from the config ------------------------------------------------

  private val configured = UserAgent.Matcher(
    List(UserAgentDesc("explorer", "^ledger-explorer/"), UserAgentDesc("mywallet", "(?i)mywallet"))
  )

  test("a client from the config wins over the built-in list") {
    assertEquals(configured.client(Some("Mozilla/5.0 (Macintosh) MyWallet/1.2")).value, "mywallet")
    assertEquals(configured.client(Some("ledger-explorer/3.1 node")).value, "explorer")
  }

  test("a config pattern is a regex searched in the raw value, case-sensitive unless it says otherwise") {
    assertEquals(configured.client(Some("proxy ledger-explorer/3.1")), UserAgent.Other)
    assertEquals(configured.client(Some("LEDGER-EXPLORER/3.1")), UserAgent.Other)
    assertEquals(configured.client(Some("MYWALLET/1.0")).value, "mywallet")
  }

  test("without a config match, the built-in list and the fallbacks apply") {
    assertEquals(configured.client(Some("curl/8.4.0")).value, "curl")
    assertEquals(configured.client(Some("my-random-bot/1.0")), UserAgent.Other)
    assertEquals(configured.client(None), UserAgent.Unknown)
  }

  test("the HTTP route names the client with the configured matcher") {
    for
      seen <- IO.ref(Option.empty[UserAgent])
      capture = new Remote:
        def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          Stream.exec(seen.set(Some(req.userAgent))) ++ RemoteMock(1, healthy = true)(req)
        def healthCheck: Check = Check.always
      routes  = LobsterServer.branch(Frontend(capture, None), ParserMode.Strict, userAgents = configured)
      request = Request[IO](Method.POST, uri"/")
        .withEntity("""{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[]}""")
        .putHeaders(Header.Raw(ci"User-Agent", "ledger-explorer/3.1"))
      _    <- routes.orNotFound.run(request).flatMap(_.body.compile.drain)
      name <- seen.get
    yield assertEquals(name.map(_.value), Some("explorer"))
  }

  // ---- log fields -----------------------------------------------------------

  test("the header is normalized once, and logged under the metric attribute name") {
    val userAgent = UserAgent.fromHeaders(Headers(Header.Raw(ci"User-Agent", "LedgerWallet/4.22.0")))
    assertEquals(userAgent.value, "ledgerwallet")
    assertEquals(userAgent.logFields.toMap, Map("user_agent.name" -> Json.fromString("ledgerwallet")))
    assertEquals(userAgent.attribute.value, "ledgerwallet")
  }

  test("absent User-Agent header is unknown") {
    assertEquals(UserAgent.fromHeaders(Headers.empty), UserAgent.Unknown)
    assertEquals(UserAgent.raw(Headers.empty), None)
  }

  test("the raw value of an unlisted client stays readable for the debug log") {
    val headers = Headers(Header.Raw(ci"User-Agent", "my-random-bot/1.0"))
    assertEquals(UserAgent.fromHeaders(headers), UserAgent.Other)
    assertEquals(UserAgent.raw(headers), Some("my-random-bot/1.0"))
  }

  // ---- metric attribute -----------------------------------------------------

  test("only the incoming request counter carries the normalized client") {
    val req = RPCRequest(
      RequestBody.single(mkJrpcRequest("eth_call")),
      userAgent = UserAgent.client(Some("LedgerWallet/4.22.0"))
    )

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
    val body = RequestBody.single(mkJrpcRequest("eth_call"))

    MetricsProbe
      .collect(meter =>
        OversizedBatchInstruments.init(meter).flatMap(_.recordRejected(body, UserAgent.client(Some("node"))))
      )
      .map { metrics =>
        val points = MetricsProbe.counterPoints(metrics, "lobster_incoming_batch_rejected_number")
        assertEquals(points.map(_.attributes("user_agent.name")), List("node"))
      }
  }
}
