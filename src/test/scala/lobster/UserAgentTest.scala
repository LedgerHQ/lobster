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

  private val configured = UserAgent.Matcher(
    List(
      UserAgentDesc("explorer", "^ledger-explorer/"),
      UserAgentDesc("mywallet", "(?i)mywallet"),
      UserAgentDesc("node-fetch", "^node-fetch/"),
      UserAgentDesc("node", "^node")
    )
  )

  private def name(raw: String): String = configured.client(Some(raw)).value

  test("a client of the config maps to its configured name") {
    assertEquals(name("ledger-explorer/3.1"), "explorer")
    assertEquals(name("Mozilla/5.0 (Macintosh) MyWallet/1.2"), "mywallet")
    assertEquals(name("node"), "node")
  }

  test("the config order decides: the first matching client wins") {
    assertEquals(name("node-fetch/1.0"), "node-fetch")
    val reversed = UserAgent.Matcher(List(UserAgentDesc("node", "^node"), UserAgentDesc("node-fetch", "^node-fetch/")))
    assertEquals(reversed.client(Some("node-fetch/1.0")).value, "node")
  }

  test("a pattern is a regex searched in the raw value, case-sensitive unless it says otherwise") {
    assertEquals(configured.client(Some("proxy ledger-explorer/3.1")), UserAgent.Other)
    assertEquals(configured.client(Some("LEDGER-EXPLORER/3.1")), UserAgent.Other)
    assertEquals(name("MYWALLET/1.0"), "mywallet")
  }

  test("without config, no client has a name: Lobster has no built-in list") {
    assertEquals(UserAgent.Matcher.empty.client(Some("curl/8.4.0")), UserAgent.Other)
    assertEquals(UserAgent.Matcher.empty.client(Some("Mozilla/5.0 (Macintosh)")), UserAgent.Other)
  }

  test("unlisted clients collapse to other, so the attribute stays bounded") {
    assertEquals(configured.client(Some("my-random-bot/1.0")), UserAgent.Other)
    assertEquals(configured.client(Some(UUID.randomUUID.toString)), UserAgent.Other)
  }

  test("a raw string is not a UserAgent, so unbounded values cannot reach a metric") {
    assert(compileErrors("""val ua: lobster.UserAgent = "my-random-bot/1.0"""").contains("Found:"))
  }

  test("absent or blank User-Agent is unknown") {
    assertEquals(configured.client(None), UserAgent.Unknown)
    assertEquals(configured.client(Some("   ")), UserAgent.Unknown)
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
    val userAgent = configured.fromHeaders(Headers(Header.Raw(ci"User-Agent", "MyWallet/4.22.0")))
    assertEquals(userAgent.value, "mywallet")
    assertEquals(userAgent.logFields.toMap, Map("user_agent.name" -> Json.fromString("mywallet")))
    assertEquals(userAgent.attribute.value, "mywallet")
  }

  test("absent User-Agent header is unknown") {
    assertEquals(configured.fromHeaders(Headers.empty), UserAgent.Unknown)
    assertEquals(UserAgent.raw(Headers.empty), None)
  }

  test("the raw value of an unlisted client stays readable for the debug log") {
    val headers = Headers(Header.Raw(ci"User-Agent", "my-random-bot/1.0"))
    assertEquals(configured.fromHeaders(headers), UserAgent.Other)
    assertEquals(UserAgent.raw(headers), Some("my-random-bot/1.0"))
  }

  // ---- metric attribute -----------------------------------------------------

  test("only the incoming request counter carries the normalized client") {
    val req = RPCRequest(
      WireBody.Built(RequestBody.single(mkJrpcRequest("eth_call"))),
      userAgent = configured.client(Some("MyWallet/4.22.0"))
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
        assertEquals(incoming.map(_.attributes("user_agent.name")), List("mywallet"))
        assertEquals(requests.map(_.attributes.contains("user_agent.name")), List(false))
      }
  }

  test("rejected oversized batches carry the normalized client") {
    val body = RequestBody.single(mkJrpcRequest("eth_call"))

    MetricsProbe
      .collect(meter =>
        OversizedBatchInstruments.init(meter).flatMap(_.recordRejected(body, configured.client(Some("node"))))
      )
      .map { metrics =>
        val points = MetricsProbe.counterPoints(metrics, "lobster_incoming_batch_rejected_number")
        assertEquals(points.map(_.attributes("user_agent.name")), List("node"))
      }
  }
}
