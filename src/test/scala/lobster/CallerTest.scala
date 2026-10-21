// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.Ref
import cats.syntax.all.*
import io.circe.Json
import io.circe.literal.*
import java.util.UUID
import lobster.Fixtures.*
import lobster.ParserMode.Strict
import lobster.remotes.HttpRemote
import lobster.remotes.Instrumented
import lobster.remotes.Layer
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.circe.CirceEntityDecoder.given
import org.http4s.circe.CirceEntityEncoder.given
import org.http4s.client.Client
import org.http4s.dsl.io.*
import org.http4s.implicits.*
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

  // ---- X-Correlation-ID parsing (BACK-12536) --------------------------------

  test("correlation id accepts printable values and rejects blank, spaced or oversized ones") {
    assertEquals(CorrelationId.parse(" abc-123 ").map(_.value), Some("abc-123"))
    assertEquals(CorrelationId.parse(""), None)
    assertEquals(CorrelationId.parse("a b"), None)
    assertEquals(CorrelationId.parse("x" * 129), None)
  }

  test("log fields carry the correlation id, the raw User-Agent and the client") {
    val caller = Caller(CorrelationId.parse("cid-1"), Some("LedgerWallet/4.22.0"))
    val fields = caller.logFields.toMap
    assertEquals(fields("ledger.correlation_id"), Json.fromString("cid-1"))
    assertEquals(fields("http.useragent"), Json.fromString("LedgerWallet/4.22.0"))
    assertEquals(fields("user_agent.name"), Json.fromString("ledgerwallet"))
  }

  // ---- end to end through the server ----------------------------------------

  private val request = json"""{"jsonrpc": "2.0", "id": 1, "method": "echo", "params": []}"""

  /**
   * Echo backend that records the X-Correlation-ID it receives.
   */
  private def server(seen: Ref[IO, List[Option[String]]]): Client[IO] =
    val backend = HttpRoutes.of[IO] { case req @ POST -> Root =>
      seen.update(_ :+ req.headers.get(CorrelationId.headerName).map(_.head.value)) *>
        Ok(json"""{"jsonrpc": "2.0", "id": 1, "result": 1}""")
    }
    val remote = HttpRemote(Client.fromHttpApp(backend.orNotFound), uri"http://node", true.pure, Version.V2, "node")
    Client.fromHttpApp(LobsterServer.branch(Frontend(remote, None), Strict).orNotFound)

  private def responseId(response: Response[IO]): Option[String] =
    response.headers.get(CorrelationId.headerName).map(_.head.value)

  test("incoming correlation id is echoed back and forwarded to the backend") {
    for
      seen <- Ref.of[IO, List[Option[String]]](Nil)
      req = Request[IO](Method.POST, uri"/")
        .withEntity(request)
        .putHeaders(Header.Raw(ci"X-Correlation-ID", "cid-42"))
      echoed    <- server(seen).run(req).use(r => r.as[Json].as(responseId(r)))
      forwarded <- seen.get
    yield
      assertEquals(echoed, Some("cid-42"))
      assertEquals(forwarded, List(Some("cid-42")))
  }

  test("no correlation id is invented when the caller sends none") {
    for
      seen   <- Ref.of[IO, List[Option[String]]](Nil)
      echoed <- server(seen)
        .run(Request[IO](Method.POST, uri"/").withEntity(request))
        .use(r => r.as[Json].as(responseId(r)))
      forwarded <- seen.get
    yield
      assertEquals(echoed, None)
      assertEquals(forwarded, List(None))
  }

  test("absent correlation id is logged as unknown") {
    val fields = Caller.fromHeaders(Headers.empty).logFields
    assertEquals(fields("ledger.correlation_id"), Some(Json.fromString("unknown")))
  }

  test("a rejected request still returns the correlation id") {
    for
      seen <- Ref.of[IO, List[Option[String]]](Nil)
      req = Request[IO](Method.POST, uri"/")
        .withEntity("not json")
        .putHeaders(Header.Raw(ci"X-Correlation-ID", "cid-bad"))
      result <- server(seen).run(req).use(r => IO.pure((r.status, responseId(r))))
    yield assertEquals(result, (Status.BadRequest, Some("cid-bad")))
  }

  // ---- metric attribute -----------------------------------------------------

  test("only the incoming request counter carries the normalized client") {
    val caller = Caller(None, Some("LedgerWallet/4.22.0-nightly.20260923143315"))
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
    val caller = Caller(None, Some("node"))
    val body   = RequestBody.single(mkJrpcRequest("eth_call"))

    MetricsProbe
      .collect(meter => OversizedBatchInstruments.init(meter).flatMap(_.recordRejected(body, caller)))
      .map { metrics =>
        val points = MetricsProbe.counterPoints(metrics, "lobster_incoming_batch_rejected_number")
        assertEquals(points.map(_.attributes("user_agent.name")), List("node"))
      }
  }
}
