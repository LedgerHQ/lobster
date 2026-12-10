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

  test("OutlierDetection applies progressive backoff capped at maxEjectionTime and decays count when healthy") {
    val cfg = OutlierDetection.Config(
      consecutiveFailures = 2,
      failureRateThreshold = 0.85,
      minRequestVolume = 50L,
      baseEjectionTime = 30.seconds,
      maxEjectionTime = 75.seconds
    )

    // 1st ejection at t = 0 -> 1 * 30s = 30s
    val s1 = OutlierDetection.record(OutlierDetection.State(), failed = true, nowNs = 0L, cfg)
    val s2 = OutlierDetection.record(s1, failed = true, nowNs = 0L, cfg)
    assertEquals(s2.ejectionCount, 1)
    assertEquals(s2.ejectedUntilNanos, Some(30.seconds.toNanos))

    // Evaluating before 30s keeps peer ejected
    val s2Early = OutlierDetection.evaluate(s2, nowNs = 29.seconds.toNanos, cfg)
    assertEquals(s2Early.ejectedUntilNanos, Some(30.seconds.toNanos))

    // Evaluating at 30s re-admits peer (ejectionCount stays 1)
    val s3 = OutlierDetection.evaluate(s2Early, nowNs = 30.seconds.toNanos, cfg)
    assertEquals(s3.ejectedUntilNanos, None)
    assertEquals(s3.ejectionCount, 1)

    // 2nd ejection at t = 31s -> 2 * 30s = 60s (until 91s)
    val s4 = OutlierDetection.record(s3, failed = true, nowNs = 31.seconds.toNanos, cfg)
    val s5 = OutlierDetection.record(s4, failed = true, nowNs = 31.seconds.toNanos, cfg)
    assertEquals(s5.ejectionCount, 2)
    assertEquals(s5.ejectedUntilNanos, Some(91.seconds.toNanos))

    // 3rd ejection at t = 92s -> min(3 * 30s, 75s) = 75s cap (until 167s)
    val s6 = OutlierDetection.evaluate(s5, nowNs = 91.seconds.toNanos, cfg)
    val s7 = OutlierDetection.record(s6, failed = true, nowNs = 92.seconds.toNanos, cfg)
    val s8 = OutlierDetection.record(s7, failed = true, nowNs = 92.seconds.toNanos, cfg)
    assertEquals(s8.ejectionCount, 3)
    assertEquals(s8.ejectedUntilNanos, Some(167.seconds.toNanos))

    // Re-admitted at 167s, then healthy intervals decay ejectionCount back down to 0
    val s9  = OutlierDetection.evaluate(s8, nowNs = 167.seconds.toNanos, cfg)
    val s10 = OutlierDetection.evaluate(s9, nowNs = 177.seconds.toNanos, cfg)
    val s11 = OutlierDetection.evaluate(s10, nowNs = 187.seconds.toNanos, cfg)
    val s12 = OutlierDetection.evaluate(s11, nowNs = 197.seconds.toNanos, cfg)
    val s13 = OutlierDetection.evaluate(s12, nowNs = 207.seconds.toNanos, cfg)
    assertEquals(s10.ejectionCount, 2)
    assertEquals(s11.ejectionCount, 1)
    assertEquals(s12.ejectionCount, 0)
    assertEquals(s13.ejectionCount, 0)
  }

  test("OutlierDetection does not count canceled requests as failures") {
    val slowChild = stubRemote(_ => Stream.eval(IO.sleep(10.seconds).as(okFrame("{}"))))

    OutlierDetection
      .make(slowChild, consecutiveFailures = 1, interval = 10.seconds, baseEjectionTime = 1.second)
      .use: od =>
        for
          fiber <- od(sampleReq).compile.drain.start
          _     <- IO.sleep(20.millis)
          _     <- fiber.cancel
          _     <- od.healthCheck.get.map(assertEquals(_, true))
        yield ()
  }
