// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.kernel.Ref
import lobster.cache.ResponseCache
import lobster.desc.*
import org.http4s.*
import org.http4s.Response as Http4sResponse
import org.http4s.client.Client
import org.typelevel.otel4s.metrics.Meter

/**
 * Verifies that [[SimpleInterpreter.compileHealthCheckAction]] builds the health-check
 * request URI correctly.
 *
 * Regression guard for the trailing-slash bug: when a node URI already contains a path
 * (e.g. AVAX `/ext/bc/C/rpc`) and `Endpoint.path` is empty, calling `addPath("")` used
 * to append a trailing slash, turning `…/rpc` into `…/rpc/` and causing HTTP 404.
 * The fix: `addPath` is only called when `path` is non-empty.
 */
class SimpleInterpreterHealthUrlTest extends munit.CatsEffectSuite:

  private val meter: Meter[IO]               = Meter.noop[IO]
  private val cache: ResponseCache           = ResponseCache.make(CacheDesc(maxBytes = 1024L))
  private val interpreter: SimpleInterpreter = new SimpleInterpreter(meter, cache)

  private val okJrpcBody = """{"jsonrpc":"2.0","id":"healthCheck","result":"0x1"}"""

  /**
   * Client that records the URI of the first request it receives.
   */
  private def capturingClient(ref: Ref[IO, Option[Uri]]): Client[IO] =
    Client.fromHttpApp(HttpApp[IO] { req =>
      ref.set(Some(req.uri)).as(Http4sResponse[IO](Status.Ok).withEntity(okJrpcBody))
    })

  private def captureHealthUri(
      endpointUri: String,
      path: String,
      action: HealthCheckActionDesc
  ): IO[Uri] =
    IO.ref(Option.empty[Uri]).flatMap { ref =>
      val endpoint = RemoteDesc.HttpEndpoint(
        name = "test",
        uri = endpointUri,
        path = path,
        healthDesc = HealthCheckDesc.AlwaysEnabled
      )
      interpreter.compileHealthCheckAction(capturingClient(ref), endpoint, action) >>
        ref.get.flatMap(IO.fromOption(_)(new Exception("no HTTP request was made")))
    }

  private val jrpcAction = HealthCheckActionDesc.CheckJrpc(
    WireRequest(RequestID.Txt("healthCheck"), RpcMethod("eth_chainId"), None)
  )

  test("AVAX-style: URI already contains path, empty Endpoint.path → no trailing slash") {
    captureHealthUri(
      endpointUri = "https://api.avax.network/ext/bc/C/rpc",
      path = "",
      action = jrpcAction
    ).map { uri =>
      assertEquals(uri.renderString, "https://api.avax.network/ext/bc/C/rpc")
    }
  }

  test("BTC-style: URI has no path, empty Endpoint.path → URI unchanged, no trailing slash") {
    captureHealthUri(
      endpointUri = "http://localhost:8332",
      path = "",
      action = jrpcAction
    ).map { uri =>
      assertEquals(uri.renderString, "http://localhost:8332")
    }
  }

  test("Endpoint.path non-empty → path appended to base URI without double slash") {
    captureHealthUri(
      endpointUri = "http://localhost:8545",
      path = "ext/bc/C/rpc",
      action = jrpcAction
    ).map { uri =>
      assertEquals(uri.renderString, "http://localhost:8545/ext/bc/C/rpc")
    }
  }

  // ── CheckHttp ────────────────────────────────────────────────────────────────
  // Same trailing-slash risk: CheckHttp calls uri.addPath(actionPath) unconditionally.
  // If actionPath = "" the same addPath("") bug applies.

  test("CheckHttp: AVAX-style URI, empty action path → no trailing slash") {
    captureHealthUri(
      endpointUri = "https://api.avax.network/ext/bc/C/rpc",
      path = "",
      action = HealthCheckActionDesc.CheckHttp("")
    ).map { uri =>
      assertEquals(uri.renderString, "https://api.avax.network/ext/bc/C/rpc")
    }
  }

  test("CheckHttp: BTC-style URI, empty action path → no trailing slash") {
    captureHealthUri(
      endpointUri = "http://localhost:8332",
      path = "",
      action = HealthCheckActionDesc.CheckHttp("")
    ).map { uri =>
      assertEquals(uri.renderString, "http://localhost:8332")
    }
  }
