// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Resource
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.client.Client
import org.http4s.implicits.*

class UpstreamErrorTaggingTest extends CatsEffectSuite:

  private val sampleReq: RPCRequest =
    RPCRequest(WireBody.Built(RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("eth_blockNumber"), None))))

  test("HttpRemote tags non-2xx responses with UpstreamHttp and connection errors with Transport") {
    val jsonRpc429 = """{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"rate limit"}}"""
    val app429     =
      HttpRoutes.of[IO] { case _ => IO.pure(Response[IO](Status.TooManyRequests).withEntity(jsonRpc429)) }.orNotFound
    val app503 =
      HttpRoutes.of[IO] { case _ => IO.pure(Response[IO](Status.ServiceUnavailable).withEntity("down")) }.orNotFound
    val failingClient = Client[IO](_ => Resource.eval(IO.raiseError(new java.io.IOException("connection refused"))))

    val remote429  = HttpRemote(Client.fromHttpApp(app429), uri"http://upstream.test", Check.always, Version.V2, "r429")
    val remote503  = HttpRemote(Client.fromHttpApp(app503), uri"http://upstream.test", Check.always, Version.V2, "r503")
    val remoteConn = HttpRemote(failingClient, uri"http://upstream.test", Check.always, Version.V2, "rconn")

    for
      f429  <- remote429(sampleReq).compile.toList
      f503  <- remote503(sampleReq).compile.toList
      fConn <- remoteConn(sampleReq).compile.toList
    yield
      val err429  = f429.collect { case e: ResponseFrame.ErrorBodyEnd => e.error }
      val err503  = f503.collect { case e: ResponseFrame.ErrorBodyEnd => e.error }
      val errConn = fConn.collect { case e: ResponseFrame.ErrorBodyEnd => e.error }

      assertEquals(err429.size, 1)
      assert(err429.head.source match
        case ErrorSource.UpstreamHttp(429, _) => true
        case _                                => false)
      assertEquals(err429.head.code, Some(-32005))

      assertEquals(err503.size, 1)
      assert(err503.head.source match
        case ErrorSource.UpstreamHttp(503, _) => true
        case _                                => false)

      assertEquals(errConn.size, 1)
      assert(errConn.head.source match
        case _: ErrorSource.Transport => true
        case _                        => false)
  }

  test("ErrorContext.failurePredicate classifies HTTP 4xx/5xx, Transport, exclusions, and jrpcErrorCodes") {
    val defaultPred = ErrorContext.isUpstreamFailure
    assertEquals(defaultPred(ErrorContext(ErrorSource.UpstreamHttp(400, "Bad Request"))), true)
    assertEquals(defaultPred(ErrorContext(ErrorSource.UpstreamHttp(401, "Unauthorized"))), true)
    assertEquals(defaultPred(ErrorContext(ErrorSource.UpstreamHttp(403, "Forbidden"))), true)
    assertEquals(defaultPred(ErrorContext(ErrorSource.UpstreamHttp(429, "Too Many Requests"))), true)
    assertEquals(defaultPred(ErrorContext(ErrorSource.UpstreamHttp(503, "Service Unavailable"))), true)
    assertEquals(defaultPred(ErrorContext(ErrorSource.Transport("timeout"))), true)
    assertEquals(defaultPred(ErrorContext(ErrorSource.Node, Some(-32000))), false)
    assertEquals(defaultPred(ErrorContext(ErrorSource.Lobster("internal"))), false)
    assertEquals(defaultPred(ErrorContext(ErrorSource.Policy)), false)

    val customPred = ErrorContext.failurePredicate(
      nonErrorHttpStatusCodes = Set(429),
      jrpcErrorCodes = Set(-32005)
    )
    assertEquals(customPred(ErrorContext(ErrorSource.UpstreamHttp(429, "Too Many Requests"))), false)
    assertEquals(customPred(ErrorContext(ErrorSource.UpstreamHttp(503, "Service Unavailable"))), true)
    assertEquals(customPred(ErrorContext(ErrorSource.Node, Some(-32005))), true)
    assertEquals(customPred(ErrorContext(ErrorSource.Node, Some(-32000))), false)
    assertEquals(customPred(ErrorContext(ErrorSource.UpstreamHttp(429, "Too Many Requests"), Some(-32005))), true)
    assertEquals(customPred(ErrorContext(ErrorSource.UpstreamHttp(429, "Too Many Requests"), Some(-32000))), false)
  }
