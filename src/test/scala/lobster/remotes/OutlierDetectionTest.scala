// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Ref
import fs2.Chunk
import fs2.Stream
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.client.Client
import org.http4s.implicits.*
import scala.concurrent.duration.*

class OutlierDetectionTest extends CatsEffectSuite:

  private val sampleReq: RPCRequest =
    RPCRequest(WireBody.Built(RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("eth_blockNumber"), None))))

  private def okFrame(json: String): ResponseFrame =
    ResponseFrame.BodyEnd(Chunk.array(json.getBytes("UTF-8")), Some(IDContext(RequestID.Num(1), 0, 0)))

  private def errorFrame(source: ErrorSource, code: Option[Int] = Some(-32603)): ResponseFrame =
    ResponseFrame.ErrorBodyEnd(
      Chunk.array("""{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"err"}}""".getBytes("UTF-8")),
      Some(IDContext(RequestID.Num(1), 0, 0)),
      ErrorContext(source, code, Some("err"))
    )

  private def stubRemote(
      respond: RPCRequest => Stream[IO, ResponseFrame],
      check: Check = Check.always
  ): Remote =
    new Remote:
      override def apply(req: RPCRequest): Stream[IO, ResponseFrame] = respond(req)
      override val healthCheck: Check                                = check

  test("OutlierDetection ejects after consecutive 5xx/429 failures and recovers after ejection time") {
    for
      mode <- Ref.of[IO, ResponseFrame](errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable")))
      child = stubRemote(_ => Stream.eval(mode.get))
      _ <- OutlierDetection
        .make(
          child,
          consecutiveFailures = 3,
          minRequestVolume = 100L,
          interval = 30.millis,
          baseEjectionTime = 80.millis,
          maxEjectionTime = 1.second
        )
        .use: od =>
          for
            // 2 failures: still healthy
            _ <- od(sampleReq).compile.drain
            _ <- od(sampleReq).compile.drain
            _ <- od.healthCheck.get.map(assertEquals(_, true))

            // 3rd consecutive failure (HTTP 429) triggers ejection -> healthCheck becomes false
            _ <- mode.set(errorFrame(ErrorSource.UpstreamHttp(429, "Too Many Requests")))
            _ <- od(sampleReq).compile.drain
            _ <- od.healthCheck.get.map(assertEquals(_, false))

            // After baseEjectionTime, interval re-admits the peer
            _ <- IO.sleep(110.millis)
            _ <- od.evaluateInterval
            _ <- od.healthCheck.get.map(assertEquals(_, true))
          yield ()
    yield ()
  }

  test("OutlierDetection ignores Node JSON-RPC errors (e.g. reverts) and does not eject") {
    val nodeErrorChild = stubRemote(_ => Stream.emit(errorFrame(ErrorSource.Node, Some(-32000))))

    OutlierDetection
      .make(nodeErrorChild, consecutiveFailures = 2, minRequestVolume = 2L, interval = 10.seconds)
      .use: od =>
        for
          _ <- od(sampleReq).compile.drain
          _ <- od(sampleReq).compile.drain
          _ <- od(sampleReq).compile.drain
          _ <- od.evaluateInterval
          _ <- od.healthCheck.get.map(assertEquals(_, true))
        yield ()
  }

  test("OutlierDetection ejects on failureRateThreshold when minRequestVolume is met") {
    for
      idx <- Ref.of[IO, Int](0)
      // 4 out of 5 fail (80% failure rate), never reaching consecutiveFailures = 10
      child = stubRemote: _ =>
        Stream.eval(idx.getAndUpdate(_ + 1)).map { i =>
          if i % 5 == 0 then okFrame("""{"jsonrpc":"2.0","id":1,"result":"0x1"}""")
          else errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable"))
        }
      _ <- OutlierDetection
        .make(
          child,
          consecutiveFailures = 10,
          failureRateThreshold = 0.75,
          minRequestVolume = 5L,
          interval = 10.seconds,
          baseEjectionTime = 200.millis
        )
        .use: od =>
          for
            _ <- od(sampleReq).compile.drain.replicateA_(5)
            _ <- od.healthCheck.get.map(assertEquals(_, true))
            _ <- od.evaluateInterval
            _ <- od.healthCheck.get.map(assertEquals(_, false))
          yield ()
    yield ()
  }

  test("HttpRemote propagates UpstreamHttp source onto decoded JSON-RPC errors so OutlierDetection ejects") {
    val jsonRpc429 = """{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"rate limit"}}"""
    val app        = HttpRoutes
      .of[IO] { case _ => IO.pure(Response[IO](Status.TooManyRequests).withEntity(jsonRpc429)) }
      .orNotFound
    val httpRemote = HttpRemote(Client.fromHttpApp(app), uri"http://upstream.test", Check.always, Version.V2, "test")

    OutlierDetection
      .make(httpRemote, consecutiveFailures = 2, interval = 10.seconds, baseEjectionTime = 200.millis)
      .use: od =>
        for
          frames1 <- od(sampleReq).compile.toList
          payload = new String(frames1.flatMap(_.bytes.toArray).toArray, "UTF-8")
          _ <- IO(assert(payload.contains("-32005"), s"expected original JSON-RPC error payload, got: $payload"))
          _ <- od(sampleReq).compile.drain
          _ <- od.healthCheck.get.map(assertEquals(_, false))
        yield ()
  }
