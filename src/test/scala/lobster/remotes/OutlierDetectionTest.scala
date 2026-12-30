// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Ref
import fs2.Chunk
import fs2.Stream
import lobster.cache.ResponseCache
import lobster.desc.CacheDesc
import lobster.desc.RemoteDesc
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.client.Client
import org.http4s.implicits.*
import scala.concurrent.duration.*

class OutlierDetectionTest extends CatsEffectSuite:

  private val sampleReq: RPCRequest =
    RPCRequest(WireBody.Built(RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("eth_blockNumber"), None))))

  private def errorFrame(source: ErrorSource, code: Option[Int] = Some(-32603)): ResponseFrame =
    ResponseFrame.ErrorBodyEnd(
      Chunk.array("""{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"err"}}""".getBytes("UTF-8")),
      IDContext(RequestID.Num(1), 0, 0),
      ErrorContext(source, code, Some("err"))
    )

  private def stubRemote(
      respond: RPCRequest => Stream[IO, ResponseFrame],
      check: Check = Check.always
  ): Remote =
    new Remote:
      override def apply(req: RPCRequest): ResponseStream = TestStream(respond(req))
      override val healthCheck: Check                     = check

  test("OutlierDetection ejects after consecutive 5xx/429 failures and recovers after ejection time") {
    for
      mode <- Ref.of[IO, ResponseFrame](errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable")))
      child = stubRemote(_ => Stream.eval(mode.get))
      _ <- OutlierDetection
        .make(
          child,
          consecutiveFailures = 3,
          baseEjectionTime = 250.millis,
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

            // After baseEjectionTime, supervised timer re-admits the peer automatically
            _ <- od.healthCheck.discrete.find(identity).compile.drain.timeout(2.seconds)
            _ <- od.healthCheck.get.map(assertEquals(_, true))
          yield ()
    yield ()
  }

  test("OutlierDetection ignores Node JSON-RPC errors (e.g. reverts) and does not eject") {
    val nodeErrorChild = stubRemote(_ => Stream.emit(errorFrame(ErrorSource.Node, Some(-32000))))

    OutlierDetection
      .make(nodeErrorChild, consecutiveFailures = 2, baseEjectionTime = 200.millis)
      .use: od =>
        for
          _ <- od(sampleReq).compile.drain
          _ <- od(sampleReq).compile.drain
          _ <- od(sampleReq).compile.drain
          _ <- od.healthCheck.get.map(assertEquals(_, true))
        yield ()
  }

  test("HttpRemote propagates UpstreamHttp source onto decoded JSON-RPC errors so OutlierDetection ejects") {
    val jsonRpc429 = """{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"rate limit"}}"""
    val app        = HttpRoutes
      .of[IO] { case _ => IO.pure(Response[IO](Status.TooManyRequests).withEntity(jsonRpc429)) }
      .orNotFound
    val httpRemote = HttpRemote(Client.fromHttpApp(app), uri"http://upstream.test", Check.always, Version.V2, "test")

    OutlierDetection
      .make(httpRemote, consecutiveFailures = 2, baseEjectionTime = 200.millis)
      .use: od =>
        for
          frames1 <- od(sampleReq).compile.toList
          payload = new String(frames1.flatMap(_.bytes.toArray).toArray, "UTF-8")
          _ <- IO(assert(payload.contains("-32005"), s"expected original JSON-RPC error payload, got: $payload"))
          _ <- od(sampleReq).compile.drain
          _ <- od.healthCheck.get.map(assertEquals(_, false))
        yield ()
  }

  test("OutlierDetection applies progressive backoff capped at maxEjectionTime and resets on success") {
    val cfg = OutlierDetection.Config(
      consecutiveFailures = 2,
      baseEjectionTime = 30.seconds,
      maxEjectionTime = 75.seconds
    )

    // 1st ejection -> 1 * 30s = 30s
    val (s1, e1) = OutlierDetection.State.Healthy().onOutcome(failed = true, cfg)
    assertEquals(e1, None)
    val (s2, e2) = s1.onOutcome(failed = true, cfg)
    assertEquals(s2, OutlierDetection.State.Ejected(ejectionCount = 1))
    assertEquals(e2, Some(OutlierDetection.Ejection(1, 30.seconds)))

    // Uneject keeps ejectionCount = 1 until a real request succeeds
    val (s3, u3) = s2.uneject
    assertEquals(s3, OutlierDetection.State.Healthy(consecutiveFailures = 0, ejectionCount = 1))
    assertEquals(u3, true)

    // 2nd ejection -> 2 * 30s = 60s
    val (s4, _)  = s3.onOutcome(failed = true, cfg)
    val (s5, e5) = s4.onOutcome(failed = true, cfg)
    assertEquals(s5, OutlierDetection.State.Ejected(ejectionCount = 2))
    assertEquals(e5, Some(OutlierDetection.Ejection(2, 60.seconds)))

    // 3rd ejection -> min(3 * 30s, 75s) = 75s cap
    val (s6, _)  = s5.uneject
    val (s7, _)  = s6.onOutcome(failed = true, cfg)
    val (s8, e8) = s7.onOutcome(failed = true, cfg)
    assertEquals(s8, OutlierDetection.State.Ejected(ejectionCount = 3))
    assertEquals(e8, Some(OutlierDetection.Ejection(3, 75.seconds)))

    // After uneject, a successful request resets ejectionCount back to 0
    val (s9, _)    = s8.uneject
    val (s10, e10) = s9.onOutcome(failed = false, cfg)
    assertEquals(e10, None)
    assertEquals(s10, OutlierDetection.State.Healthy(consecutiveFailures = 0, ejectionCount = 0))
  }

  test("OutlierDetection does not count canceled requests as failures") {
    for
      started <- cats.effect.Deferred[IO, Unit]
      slowChild = stubRemote(_ => Stream.eval(started.complete(()) *> IO.never[ResponseFrame]))
      _ <- OutlierDetection
        .make(slowChild, consecutiveFailures = 1, baseEjectionTime = 1.second)
        .use: od =>
          for
            fiber <- od(sampleReq).compile.drain.start
            _     <- started.get
            _     <- fiber.cancel
            _     <- od.healthCheck.get.map(assertEquals(_, true))
          yield ()
    yield ()
  }

  test("OutlierDetection ejects on JSON-RPC error code/message matched by custom isFailure predicate") {
    val jsonRpcRateLimit = ResponseFrame.ErrorBodyEnd(
      Chunk.array(
        """{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"daily limit exceeded"}}""".getBytes("UTF-8")
      ),
      IDContext(RequestID.Num(1), 0, 0),
      ErrorContext(ErrorSource.Node, Some(-32005), Some("daily limit exceeded"))
    )
    val child = stubRemote(_ => Stream.emit(jsonRpcRateLimit))

    OutlierDetection
      .make(
        child,
        consecutiveFailures = 2,
        baseEjectionTime = 200.millis,
        isFailure = err =>
          ErrorContext.isUpstreamFailure(err) || err.code.contains(-32005) || err.message.exists(_.contains("limit"))
      )
      .use: od =>
        for
          _ <- od(sampleReq).compile.drain
          _ <- od.healthCheck.get.map(assertEquals(_, true))
          _ <- od(sampleReq).compile.drain
          _ <- od.healthCheck.get.map(assertEquals(_, false))
        yield ()
  }

  test("TOML config parses OutlierDetection with defaults and custom HTTP/JRPC error codes") {
    val toml =
      """
        |[remote.backends.n1]
        |type = "HttpEndpoint"
        |name = "n1"
        |uri = "http://n1.local"
        |
        |[remote.backends.od_default]
        |type = "OutlierDetection"
        |name = "default-guard"
        |remote = "n1"
        |
        |[remote.backends.od_custom]
        |type = "OutlierDetection"
        |name = "custom-guard"
        |remote = "n1"
        |consecutiveFailures = 3
        |baseEjectionTime = "15s"
        |maxEjectionTime = "2m"
        |nonErrorHttpStatusCodes = [501]
        |jrpcErrorCodes = [-32005]
        |
        |[remote.frontends.main]
        |httpPath = "/rpc"
        |remote = "od_custom"
        |""".stripMargin

    val desc = lobster.config.parse(toml).fold(e => fail(s"parse failed: $e"), identity)
    desc.remote.backends("od_default") match
      case d: lobster.desc.RemoteDesc.OutlierDetection =>
        assertEquals(d.consecutiveFailures, 5)
        assertEquals(d.baseEjectionTime, 30.seconds)
        assertEquals(d.maxEjectionTime, 5.minutes)
        assertEquals(d.nonErrorHttpStatusCodes, Nil)
        assertEquals(d.jrpcErrorCodes, Nil)
      case other => fail(s"unexpected: $other")

    desc.remote.backends("od_custom") match
      case d: lobster.desc.RemoteDesc.OutlierDetection =>
        assertEquals(d.consecutiveFailures, 3)
        assertEquals(d.baseEjectionTime, 15.seconds)
        assertEquals(d.maxEjectionTime, 2.minutes)
        assertEquals(d.nonErrorHttpStatusCodes, List(501))
        assertEquals(d.jrpcErrorCodes, List(-32005))
      case other => fail(s"unexpected: $other")
  }

  test("ejectionDuration always caps at maxEjectionTime even when max < base") {
    assertEquals(OutlierDetection.ejectionDuration(30.seconds, 10.seconds, 1), 10.seconds)
    assertEquals(OutlierDetection.ejectionDuration(30.seconds, 10.seconds, 3), 10.seconds)
    assertEquals(OutlierDetection.ejectionDuration(10.seconds, 25.seconds, 1), 10.seconds)
    assertEquals(OutlierDetection.ejectionDuration(10.seconds, 25.seconds, 2), 20.seconds)
    assertEquals(OutlierDetection.ejectionDuration(10.seconds, 25.seconds, 3), 25.seconds)
  }

  test("applyJitter stays within [90%, 100%] of duration and never exceeds cap") {
    assertEquals(OutlierDetection.applyJitter(30.seconds, 0.0), 27.seconds)
    assertEquals(OutlierDetection.applyJitter(30.seconds, 0.5), 28500.millis)
    assertEquals(OutlierDetection.applyJitter(30.seconds, 1.0), 30.seconds)
    assertEquals(OutlierDetection.applyJitter(1.nanos, 0.0), 1.nanos)
  }

  test("OutlierDetection ejects on stream errors and re-raises the original exception") {
    val boom     = new RuntimeException("upstream connection reset")
    val errChild = stubRemote(_ => Stream.raiseError[IO](boom))

    OutlierDetection
      .make(errChild, consecutiveFailures = 2, baseEjectionTime = 200.millis)
      .use: od =>
        for
          e1 <- od(sampleReq).compile.drain.attempt
          _  <- IO(assertEquals(e1, Left(boom)))
          _  <- od.healthCheck.get.map(assertEquals(_, true))
          e2 <- od(sampleReq).compile.drain.attempt
          _  <- IO(assertEquals(e2, Left(boom)))
          _  <- od.healthCheck.get.map(assertEquals(_, false))
        yield ()
  }

  test("OutlierDetection resets consecutive failure streak on an interleaved success") {
    val okFrame = ResponseFrame.BodyEnd(
      Chunk.array("""{"jsonrpc":"2.0","id":1,"result":"0x1"}""".getBytes("UTF-8")),
      IDContext(RequestID.Num(1), 0, 0)
    )
    val errFrame = errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable"))

    for
      frameRef <- Ref.of[IO, ResponseFrame](errFrame)
      child = stubRemote(_ => Stream.eval(frameRef.get))
      _ <- OutlierDetection
        .make(child, consecutiveFailures = 3, baseEjectionTime = 200.millis)
        .use: od =>
          for
            // 2 failures, then 1 success resets streak back to 0
            _ <- od(sampleReq).compile.drain
            _ <- od(sampleReq).compile.drain
            _ <- frameRef.set(okFrame)
            _ <- od(sampleReq).compile.drain
            // 2 more failures still below threshold of 3
            _ <- frameRef.set(errFrame)
            _ <- od(sampleReq).compile.drain
            _ <- od(sampleReq).compile.drain
            _ <- od.healthCheck.get.map(assertEquals(_, true))
            // 3rd consecutive failure ejects
            _ <- od(sampleReq).compile.drain
            _ <- od.healthCheck.get.map(assertEquals(_, false))
          yield ()
    yield ()
  }

  test("OutlierDetection composes child healthCheck with ejection state") {
    for
      childHealth <- fs2.concurrent.SignallingRef.of[IO, Boolean](false)
      child = stubRemote(_ => Stream.empty, check = childHealth)
      _ <- OutlierDetection
        .make(child, consecutiveFailures = 2, baseEjectionTime = 200.millis)
        .use: od =>
          for
            _ <- od.healthCheck.get.map(assertEquals(_, false))
            _ <- childHealth.set(true)
            _ <- od.healthCheck.get.map(assertEquals(_, true))
          yield ()
    yield ()
  }

  test("the interpreter labels ejections with the name of the guarded inline remote") {
    val node     = RemoteDesc.Ref("node")
    val upstream = stubRemote(_ => Stream.emit(errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable"))))
    val rewrite  = RemoteDesc.Rewrite("compat", node, Map.empty)
    val guard    = RemoteDesc.OutlierDetection("guard", rewrite, consecutiveFailures = 1)

    for
      metrics <- MetricsProbe.collect: meter =>
        new SimpleInterpreter(meter, ResponseCache.make(CacheDesc(1024L)))
          .run(guard, Map.empty)
          .runA(Map(node -> upstream))
          .use: remote =>
            remote(sampleReq).compile.drain
      points = MetricsProbe.counterPoints(metrics, "lobster_outlier_detection_ejections_number")
    yield assertEquals(points, List(MetricsProbe.Point(Map("remote.name" -> "compat"), 1L)))
  }

  test("OutlierDetection triggers a single ejection and OTEL counter increment under concurrent failures") {
    import cats.syntax.parallel.*

    val failingChild = stubRemote(_ => Stream.emit(errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable"))))
    for
      metrics <- MetricsProbe.collect: meter =>
        for
          instruments <- OutlierDetectionInstruments.init("eth-node-1", meter)
          _           <- OutlierDetection
            .make(failingChild, consecutiveFailures = 3, baseEjectionTime = 500.millis, instruments = instruments)
            .use: od =>
              for
                _ <- List.fill(20)(od(sampleReq).compile.drain).parSequence_
                _ <- od.healthCheck.get.map(assertEquals(_, false))
              yield ()
        yield ()
      points = MetricsProbe.counterPoints(metrics, "lobster_outlier_detection_ejections_number")
      _ <- IO(assertEquals(points, List(MetricsProbe.Point(Map("remote.name" -> "eth-node-1"), 1L))))
    yield ()
  }

  test("TOML config rejects non-positive consecutiveFailures, baseEjectionTime, and maxEjectionTime") {
    def mkToml(extra: String): String =
      s"""
         |[remote.backends.n1]
         |type = "HttpEndpoint"
         |name = "n1"
         |uri = "http://n1.local"
         |
         |[remote.backends.od]
         |type = "OutlierDetection"
         |name = "guard"
         |remote = "n1"
         |$extra
         |
         |[remote.frontends.main]
         |httpPath = "/rpc"
         |remote = "od"
         |""".stripMargin

    assert(lobster.config.parse(mkToml("consecutiveFailures = 0")).isLeft)
    assert(lobster.config.parse(mkToml("consecutiveFailures = -2")).isLeft)
    assert(lobster.config.parse(mkToml("""baseEjectionTime = "0s"""")).isLeft)
    assert(lobster.config.parse(mkToml("""maxEjectionTime = "0s"""")).isLeft)
  }
