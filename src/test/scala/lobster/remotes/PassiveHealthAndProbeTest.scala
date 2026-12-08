// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Ref
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import munit.CatsEffectSuite
import scala.concurrent.duration.*

class PassiveHealthAndProbeTest extends CatsEffectSuite:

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

  private def stubRemote(respond: RPCRequest => Stream[IO, ResponseFrame]): Remote =
    new Remote:
      override def apply(req: RPCRequest): Stream[IO, ResponseFrame] = respond(req)
      override val healthCheck: Check                                = Check.always

  test("PassiveHealthRemote classifies 429, 5xx, EmptyResult, and trips circuit breaker on consecutive 5xx") {
    val config = PassiveHealthConfig(
      windowSize = 20,
      circuitBreaker = Some(CircuitBreakerConfig(failureThresholdCount = 2, halfOpenAfter = 10.minutes))
    )

    for
      calls <- Ref.of[IO, Int](0)
      mode  <- Ref.of[IO, ResponseFrame](okFrame("""{"jsonrpc":"2.0","id":1,"result":"0x1"}"""))
      child = stubRemote(_ => Stream.eval(calls.update(_ + 1) *> mode.get))
      obs <- PassiveHealthRemote.make(child, config)

      // 1) HTTP 429 increments throttleCount, does NOT trip circuit breaker
      _  <- mode.set(errorFrame(ErrorSource.UpstreamHttp(429, "Too Many Requests")))
      _  <- obs(sampleReq).compile.drain
      h1 <- obs.healthCheck.get
      _  <- IO(assertEquals(h1.trafficSnapshots.head.throttleCount, 1L))
      _  <- IO(assertEquals(h1.trafficSnapshots.head.errorCount, 0L))
      _  <- IO(assertEquals(HealthPolicy.isAvailable(h1), true))

      // 2) EmptyResult increments emptyCount, does NOT trip circuit breaker
      _  <- mode.set(errorFrame(ErrorSource.EmptyResult, code = None))
      _  <- obs(sampleReq).compile.drain
      h2 <- obs.healthCheck.get
      _  <- IO(assertEquals(h2.trafficSnapshots.head.emptyCount, 1L))
      _  <- IO(assertEquals(HealthPolicy.isAvailable(h2), true))

      // 3) Two consecutive 503s open the circuit breaker and fast-fail subsequent calls
      _                   <- mode.set(errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable")))
      _                   <- obs(sampleReq).compile.drain
      _                   <- obs(sampleReq).compile.drain
      h3                  <- obs.healthCheck.get
      _                   <- IO(assertEquals(HealthPolicy.isAvailable(h3), false))
      callsBeforeFastFail <- calls.get
      _                   <- obs(sampleReq).compile.drain
      callsAfterFastFail  <- calls.get
      _                   <- IO(assertEquals(callsAfterFastFail, callsBeforeFastFail))
    yield ()
  }

  test("ObservationProbeRemote polls generic Forest probes and LoadBalancer routes away from lagging node") {
    val probe = ProbeSpec.Forest(
      period = 50.millis,
      openProbe = NodeProbe(
        request = WireRequest(RequestID.Num(1), RpcMethod("eth_getBlockByNumber"), None),
        keyPath = List("result", "hash"),
        parentPath = List("result", "parentHash"),
        heightPath = List("result", "number"),
        heightDecoder = HeightDecoder.Hex
      )
    )

    def nodeWithHeader(tag: String, hash: String, parent: String, hexNum: String): Remote =
      stubRemote { req =>
        val method  = req.body.parsed.values.head.method.value
        val payload =
          if method == "eth_getBlockByNumber" then
            s"""{"jsonrpc":"2.0","id":1,"result":{"hash":"$hash","parentHash":"$parent","number":"$hexNum"}}"""
          else s"""{"jsonrpc":"2.0","id":1,"result":"$tag"}"""
        Stream.emit(okFrame(payload))
      }

    val rA = nodeWithHeader("A", "0xaaa", "0x099", "0x64") // height 100
    val rB = nodeWithHeader("B", "0xaaa", "0x099", "0x64") // height 100
    val rC = nodeWithHeader("C", "0xccc", "0x059", "0x3c") // height 60 (lag 40)

    val policy = RoutingHealthPolicy(maxLag = Some(5L), minCorroboration = 2)

    val resources = for
      oA <- ObservationProbeRemote.resource(rA, List(probe))
      oB <- ObservationProbeRemote.resource(rB, List(probe))
      oC <- ObservationProbeRemote.resource(rC, List(probe))
    yield (oA, oB, oC)

    resources.use { case (oA, oB, oC) =>
      for
        _         <- IO.sleep(150.millis) // allow initial polls to populate Health AST
        lb        <- LoadBalancer.roundRobin(List(oA, oB, oC), policy)
        responses <- (1 to 6).toList.traverse { _ =>
          lb(sampleReq).compile.toList.map(fs => new String(fs.flatMap(_.bytes.toArray).toArray, "UTF-8"))
        }
        _ <- IO(
          assert(
            responses.forall(r => r.contains("\"A\"") || r.contains("\"B\"")),
            s"unexpected lagging node hit: $responses"
          )
        )
        _ <- IO(assert(!responses.exists(_.contains("\"C\"")), s"lagging node C should be excluded: $responses"))
      yield ()
    }
  }

  test("ObservationProbeRemote supports scalar Height (e.g. Solana getSlot) and Readiness probes without labels") {
    val slotProbe = ProbeSpec.Height(
      period = 50.millis,
      request = WireRequest(RequestID.Num(1), RpcMethod("getSlot"), None),
      valuePath = List("result"),
      decoder = HeightDecoder.IntNumber
    )
    val healthProbe = ProbeSpec.Readiness(
      period = 50.millis,
      request = WireRequest(RequestID.Num(1), RpcMethod("getHealth"), None),
      valuePath = List("result"),
      expected = Json.fromString("ok")
    )

    def solanaNode(tag: String, slot: Long, health: String): Remote =
      stubRemote { req =>
        val method  = req.body.parsed.values.head.method.value
        val payload = method match
          case "getSlot"   => s"""{"jsonrpc":"2.0","id":1,"result":$slot}"""
          case "getHealth" => s"""{"jsonrpc":"2.0","id":1,"result":"$health"}"""
          case _           => s"""{"jsonrpc":"2.0","id":1,"result":"$tag"}"""
        Stream.emit(okFrame(payload))
      }

    val rA = solanaNode("A", 300_005L, "ok")
    val rB = solanaNode("B", 300_002L, "ok")
    val rC = solanaNode("C", 300_005L, "behind") // fails readiness probe
    val rD = solanaNode("D", 299_000L, "ok")     // lags by 1002 slots

    val policy = RoutingHealthPolicy(maxLag = Some(10L), minCorroboration = 2)

    val resources = for
      oA <- ObservationProbeRemote.resource(rA, List(slotProbe, healthProbe))
      oB <- ObservationProbeRemote.resource(rB, List(slotProbe, healthProbe))
      oC <- ObservationProbeRemote.resource(rC, List(slotProbe, healthProbe))
      oD <- ObservationProbeRemote.resource(rD, List(slotProbe, healthProbe))
    yield (oA, oB, oC, oD)

    resources.use { case (oA, oB, oC, oD) =>
      for
        _         <- IO.sleep(150.millis)
        lb        <- LoadBalancer.roundRobin(List(oA, oB, oC, oD), policy)
        responses <- (1 to 8).toList.traverse { _ =>
          lb(sampleReq).compile.toList.map(fs => new String(fs.flatMap(_.bytes.toArray).toArray, "UTF-8"))
        }
        _ <- IO(
          assert(
            responses.forall(r => r.contains("\"A\"") || r.contains("\"B\"")),
            s"expected only healthy fresh nodes A/B, got: $responses"
          )
        )
      yield ()
    }
  }

  test("Failover respects failoverOnEmptyResult declaratively") {
    val emptyPrimary = stubRemote(_ => Stream.emit(errorFrame(ErrorSource.EmptyResult, code = None)))
    val okSecondary  = stubRemote(_ => Stream.emit(okFrame("""{"jsonrpc":"2.0","id":1,"result":"from-secondary"}""")))

    for
      // Default: empty result fails over to secondary
      foDefault = Failover(emptyPrimary, okSecondary, failoverOnEmptyResult = true)
      res1 <- foDefault(sampleReq).compile.toList
      _    <- IO(assert(new String(res1.flatMap(_.bytes.toArray).toArray, "UTF-8").contains("from-secondary")))

      // Disabled: empty result is returned as-is without hitting secondary
      foNoEmpty = Failover(emptyPrimary, okSecondary, failoverOnEmptyResult = false)
      res2 <- foNoEmpty(sampleReq).compile.toList
      _    <- IO(assert(res2.exists {
        case ResponseFrame.ErrorBodyEnd(_, _, ErrorContext(ErrorSource.EmptyResult, _, _)) => true
        case _                                                                             => false
      }))
    yield ()
  }

  test("Failover and Fallback skip lagging primary when RoutingHealthPolicy enforces maxLag") {
    val policy = RoutingHealthPolicy(maxLag = Some(2L), minCorroboration = 1)
    val now    = java.time.Instant.parse("2026-12-07T12:00:00Z")

    val primaryId   = RemoteId("primary")
    val secondaryId = RemoteId("secondary")

    val laggingPrimary = new Remote:
      override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
        Stream.emit(okFrame("""{"jsonrpc":"2.0","id":1,"result":"from-primary"}"""))
      override val healthCheck: Check = Check.constant(
        Health.alwaysEnabled.withTip(TipObs.singleOpen(primaryId, "h90", "h89", 90L, now))
      )

    val freshSecondary = new Remote:
      override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
        Stream.emit(okFrame("""{"jsonrpc":"2.0","id":1,"result":"from-secondary"}"""))
      override val healthCheck: Check = Check.constant(
        Health.alwaysEnabled.withTip(TipObs.singleOpen(secondaryId, "h100", "h99", 100L, now))
      )

    val fo = Failover(laggingPrimary, freshSecondary, policy = policy)
    val fb = Fallback(laggingPrimary, freshSecondary, policy = policy)

    for
      foRes <- fo(sampleReq).compile.toList.map(fs => new String(fs.flatMap(_.bytes.toArray).toArray, "UTF-8"))
      fbRes <- fb(sampleReq).compile.toList.map(fs => new String(fs.flatMap(_.bytes.toArray).toArray, "UTF-8"))
      _     <- IO(assert(foRes.contains("from-secondary"), s"expected Failover to skip lagging primary: $foRes"))
      _     <- IO(assert(fbRes.contains("from-secondary"), s"expected Fallback to skip lagging primary: $fbRes"))
    yield ()
  }

  test("PassiveHealthRemote expires stale errors after windowTtl and projects HalfOpen after halfOpenAfter") {
    val config = PassiveHealthConfig(
      windowSize = 10,
      windowTtl = 80.millis,
      circuitBreaker = Some(CircuitBreakerConfig(failureThresholdCount = 1, halfOpenAfter = 80.millis))
    )
    val failingChild = stubRemote(_ => Stream.emit(errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable"))))

    for
      obs <- PassiveHealthRemote.make(failingChild, config)
      _   <- obs(sampleReq).compile.drain
      h1  <- obs.healthCheck.get
      _   <- IO(assertEquals(HealthPolicy.isAvailable(h1), false))
      _   <- IO(assertEquals(h1.trafficSnapshots.head.errorCount, 1L))
      _   <- IO.sleep(120.millis)
      h2  <- obs.healthCheck.get
      _   <- IO(assertEquals(HealthPolicy.isAvailable(h2), true))
      _   <- IO(assertEquals(h2.trafficSnapshots.head.total, 0L))
    yield ()
  }

  test("ObservationProbeRemote marks Readiness false when child stream raises an error") {
    val probe = ProbeSpec.Readiness(
      period = 40.millis,
      request = WireRequest(RequestID.Num(1), RpcMethod("getHealth"), None),
      valuePath = List("result"),
      expected = Json.fromString("ok")
    )

    for
      failRef <- Ref.of[IO, Boolean](false)
      child = stubRemote { _ =>
        Stream.eval(failRef.get).flatMap {
          case false => Stream.emit(okFrame("""{"jsonrpc":"2.0","id":1,"result":"ok"}"""))
          case true  => Stream.raiseError[IO](new RuntimeException("connection reset"))
        }
      }
      _ <- ObservationProbeRemote.resource(child, List(probe)).use { obs =>
        for
          _  <- IO.sleep(80.millis)
          h1 <- obs.healthCheck.get
          _  <- IO(assertEquals(HealthPolicy.isAvailable(h1), true))
          _  <- failRef.set(true)
          _  <- IO.sleep(100.millis)
          h2 <- obs.healthCheck.get
          _  <- IO(assertEquals(HealthPolicy.isAvailable(h2), false))
        yield ()
      }
    yield ()
  }
