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
import scala.concurrent.duration.*

class LoadBalancerPeakEwmaTest extends CatsEffectSuite:

  private val sampleReq: RPCRequest =
    RPCRequest(WireBody.Built(RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("eth_blockNumber"), None))))

  private def okFrame(tag: String): ResponseFrame =
    ResponseFrame.BodyEnd(
      Chunk.array(s"""{"jsonrpc":"2.0","id":1,"result":"$tag"}""".getBytes("UTF-8")),
      Some(IDContext(RequestID.Num(1), 0, 0))
    )

  private def timedRemote(tag: String, delay: FiniteDuration, hits: Ref[IO, Int], check: Check = Check.always): Remote =
    new Remote:
      override val healthCheck: Check                                = check
      override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
        Stream.eval(hits.update(_ + 1) *> IO.sleep(delay).as(okFrame(tag)))

  test("LoadBalancer.peakEwma steers traffic toward faster peer and excludes unhealthy peers") {
    for
      fastHits <- Ref.of[IO, Int](0)
      slowHits <- Ref.of[IO, Int](0)
      downHits <- Ref.of[IO, Int](0)
      fast = timedRemote("fast", 1.millis, fastHits)
      slow = timedRemote("slow", 40.millis, slowHits)
      down = timedRemote("down", 1.millis, downHits, Check.never)
      lb <- LoadBalancer.peakEwma(List(fast, slow, down), decay = 10.seconds)
      _  <- lb(sampleReq).compile.drain.replicateA_(20)
      f  <- fastHits.get
      s  <- slowHits.get
      d  <- downHits.get
      _  <- IO(assertEquals(d, 0, "unhealthy peer must never be selected"))
      _  <- IO(assert(f > s, s"expected fast peer ($f) to receive more traffic than slow peer ($s)"))
    yield ()
  }

  test("LoadBalancer.peakEwma probes unobserved peers without starving them") {
    for
      slowerHits <- Ref.of[IO, Int](0)
      fasterHits <- Ref.of[IO, Int](0)
      slower = timedRemote("slower", 10.millis, slowerHits)
      faster = timedRemote("faster", 1.millis, fasterHits)
      lb <- LoadBalancer.peakEwma(List(slower, faster), decay = 40.millis)
      _  <- (lb(sampleReq).compile.drain *> IO.sleep(10.millis)).replicateA_(15)
      sh <- slowerHits.get
      fh <- fasterHits.get
      _  <- IO(assert(fh > 0, s"unobserved faster peer must not starve (faster=$fh, slower=$sh)"))
      _  <- IO(assert(fh >= sh, s"faster peer ($fh) should receive at least as much traffic as slower ($sh)"))
    yield ()
  }

  test("ObservedPeer.release keeps updatedAtNanos monotonic when an older timestamp arrives out of order") {
    val decayNs = 10.seconds.toNanos.toDouble
    val dummy   = new Remote:
      override val healthCheck: Check                                = Check.always
      override def apply(req: RPCRequest): Stream[IO, ResponseFrame] = Stream.empty
    for
      stateRef <- Ref.of[IO, PeakEwma.PeerState](PeakEwma.PeerState(0L, 0.0, 0L, observed = false))
      peer = new PeakEwma.ObservedPeer(dummy, stateRef)
      _ <- peer.acquire *> peer.acquire
      // Fiber B finishes later at t = 10s with a 500ms spike
      _ <- peer.release(
        PeakEwma.ReleaseOutcome.Succeeded(500.millis.toNanos.toDouble),
        nowNanos = 10.seconds.toNanos,
        decayNanos = decayNs
      )
      // Preempted Fiber A finishes with an older timestamp t = 2s and a fast 5ms latency
      _ <- peer.release(
        PeakEwma.ReleaseOutcome.Succeeded(5.millis.toNanos.toDouble),
        nowNanos = 2.seconds.toNanos,
        decayNanos = decayNs
      )
      st   <- peer.state
      cost <- peer.cost(nowNanos = 10.seconds.toNanos, decayNanos = decayNs)
      _    <- IO(assertEquals(st.updatedAtNanos, 10.seconds.toNanos, "updatedAtNanos must never move backward"))
      _    <- IO(assertEquals(cost, st.latencyNanos, "cost at t=10s must not artificially decay a fresh spike"))
    yield ()
  }

  test("ObservedPeer.cost never inflates latency on older timestamps and decays monotonically as idle time advances") {
    val decayNs = 10.seconds.toNanos.toDouble
    val spikeNs = 500.millis.toNanos.toDouble
    val dummy   = new Remote:
      override val healthCheck: Check                                = Check.always
      override def apply(req: RPCRequest): Stream[IO, ResponseFrame] = Stream.empty
    for
      stateRef <- Ref.of[IO, PeakEwma.PeerState](PeakEwma.PeerState(0L, 0.0, 0L, observed = false))
      peer = new PeakEwma.ObservedPeer(dummy, stateRef)
      _ <- peer.acquire
      _ <- peer.release(
        PeakEwma.ReleaseOutcome.Succeeded(spikeNs),
        nowNanos = 10.seconds.toNanos,
        decayNanos = decayNs
      )
      costOld   <- peer.cost(nowNanos = 5.seconds.toNanos, decayNanos = decayNs)
      costAt10s <- peer.cost(nowNanos = 10.seconds.toNanos, decayNanos = decayNs)
      costAt20s <- peer.cost(nowNanos = 20.seconds.toNanos, decayNanos = decayNs)
      costAt40s <- peer.cost(nowNanos = 40.seconds.toNanos, decayNanos = decayNs)
      _         <- IO(assert(costOld <= spikeNs, s"older timestamp must not inflate cost ($costOld > $spikeNs)"))
      _         <- IO(assertEquals(costOld, costAt10s))
      _         <- IO(assert(costAt10s > costAt20s && costAt20s > costAt40s, "cost must strictly decrease while idle"))
    yield ()
  }

  test("LoadBalancer.peakEwma ignores latency for JSON-RPC errors matched by custom isFailure predicate") {
    val rateLimitFrame = ResponseFrame.ErrorBodyEnd(
      Chunk.array("""{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"rate limit"}}""".getBytes("UTF-8")),
      Some(IDContext(RequestID.Num(1), 0, 0)),
      ErrorContext(ErrorSource.Node, Some(-32005), Some("rate limit"))
    )
    for
      failSlow <- Ref.of[IO, Boolean](false)
      slow = new Remote:
        override val healthCheck: Check                                = Check.always
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          Stream.eval:
            failSlow.get.flatMap:
              case true  => IO.pure(rateLimitFrame)
              case false => IO.sleep(40.millis).as(okFrame("slow"))
      strategy <- PeakEwma.make(
        List(slow),
        decay = 10.seconds,
        isFailure = err => ErrorContext.isUpstreamFailure(err) || err.code.contains(-32005)
      )
      lb = new LoadBalancer(strategy)
      // First request establishes ~40ms latency
      _      <- lb(sampleReq).compile.drain
      before <- strategy.peerStates.map(_.head)
      // Fast JSON-RPC -32005 error must not alter latencyNanos or updatedAtNanos
      _     <- failSlow.set(true)
      _     <- lb(sampleReq).compile.drain.replicateA_(5)
      after <- strategy.peerStates.map(_.head)
      _     <- IO(assertEquals(after.latencyNanos, before.latencyNanos))
      _     <- IO(assertEquals(after.updatedAtNanos, before.updatedAtNanos))
    yield ()
  }

  test("TOML config parses LoadBalancer PeakEwma strategy with defaults and custom error codes") {
    val toml =
      """
        |[remote.backends.n1]
        |type = "HttpEndpoint"
        |name = "n1"
        |uri = "http://n1.local"
        |
        |[remote.backends.n2]
        |type = "HttpEndpoint"
        |name = "n2"
        |uri = "http://n2.local"
        |
        |[remote.backends.pool_default]
        |type = "LoadBalancer"
        |remotes = [{ remote = "n1", weight = 1 }, { remote = "n2", weight = 1 }]
        |
        |[remote.backends.pool_ewma]
        |type = "LoadBalancer"
        |strategy = { type = "PeakEwma", decay = "5s", nonErrorHttpStatusCodes = [429], jrpcErrorCodes = [-32005, -32603] }
        |remotes = [{ remote = "n1", weight = 1 }, { remote = "n2", weight = 1 }]
        |
        |[remote.frontends.main]
        |httpPath = "/rpc"
        |remote = "pool_ewma"
        |""".stripMargin

    val desc = lobster.config.parse(toml).fold(e => fail(s"parse failed: $e"), identity)
    desc.remote.backends("pool_default") match
      case lobster.desc.RemoteDesc.LoadBalancer(_, strat) =>
        assertEquals(strat, lobster.desc.LoadBalancerStrategyDesc.WeightedRoundRobin)
      case other => fail(s"unexpected: $other")

    desc.remote.backends("pool_ewma") match
      case lobster.desc.RemoteDesc.LoadBalancer(_, strat: lobster.desc.LoadBalancerStrategyDesc.PeakEwma) =>
        assertEquals(strat.decay, 5.seconds)
        assertEquals(strat.nonErrorHttpStatusCodes, List(429))
        assertEquals(strat.jrpcErrorCodes, List(-32005, -32603))
        val pred = ErrorContext.failurePredicate(strat.nonErrorHttpStatusCodes.toSet, strat.jrpcErrorCodes.toSet)
        assertEquals(pred(ErrorContext(ErrorSource.UpstreamHttp(429, "Too Many Requests"))), false)
        assertEquals(pred(ErrorContext(ErrorSource.UpstreamHttp(503, "Service Unavailable"))), true)
        assertEquals(pred(ErrorContext(ErrorSource.Node, Some(-32005))), true)
        assertEquals(pred(ErrorContext(ErrorSource.Node, Some(-32000))), false)
        // JSON-RPC error codes are also honored when returned on a non-2xx HTTP status (e.g. HTTP 400)
        assertEquals(pred(ErrorContext(ErrorSource.UpstreamHttp(400, "Bad Request"), Some(-32005))), true)
        assertEquals(pred(ErrorContext(ErrorSource.UpstreamHttp(400, "Bad Request"), Some(-32000))), false)
      case other => fail(s"unexpected: $other")
  }

  test("failed cold probe does not leave peer at zero cost and starve healthy peers") {
    for
      healthyCount <- Ref.of[IO, Int](0)
      brokenCount  <- Ref.of[IO, Int](0)
      healthy = timedRemote("healthy", 5.millis, healthyCount)
      broken  = new Remote:
        override val healthCheck: Check                                = Check.always
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          Stream.eval(
            brokenCount
              .update(_ + 1)
              .as(
                ResponseFrame.ErrorBodyEnd(
                  Chunk.empty,
                  None,
                  ErrorContext(ErrorSource.UpstreamHttp(503, "Service Unavailable"))
                )
              )
          )
      lb <- LoadBalancer.peakEwma(List(healthy, broken), decay = 10.seconds)
      _  <- lb(sampleReq).compile.drain.replicateA_(20)
      h  <- healthyCount.get
      b  <- brokenCount.get
    yield
      assert(
        h >= 18,
        s"healthy peer should receive almost all traffic after broken cold probe, got healthy=$h broken=$b"
      )
      assert(b <= 2, s"broken peer should only be probed initially, got healthy=$h broken=$b")
  }

  test("ObservedPeer handles negative monotonic nanoTime without pinning updatedAtNanos to 0") {
    for
      hits <- Ref.of[IO, Int](0)
      remote = timedRemote("r", 0.millis, hits)
      ref <- Ref.of[IO, PeakEwma.PeerState](PeakEwma.PeerState(0L, 0.0, 0L, observed = false))
      peer = new PeakEwma.ObservedPeer(remote, ref)
      t0   = -10_000_000_000L
      _   <- peer.acquire
      _   <- peer.release(PeakEwma.ReleaseOutcome.Succeeded(5_000_000.0), nowNanos = t0, decayNanos = 1_000_000_000.0)
      st1 <- ref.get
      costAt0 <- peer.cost(nowNanos = t0, decayNanos = 1_000_000_000.0)
      costAt1 <- peer.cost(nowNanos = t0 + 1_000_000_000L, decayNanos = 1_000_000_000.0)
    yield
      assertEquals(st1.updatedAtNanos, t0)
      assertEqualsDouble(costAt0, 5_000_000.0, 1e-6)
      assert(costAt1 < costAt0 * 0.5, s"expected decay after 1*decay, got costAt0=$costAt0 costAt1=$costAt1")
  }

  test("client cancellation during cold probe does not penalize or mark peer observed") {
    for
      started <- cats.effect.Deferred[IO, Unit]
      slow = new Remote:
        override val healthCheck: Check                                = Check.always
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          Stream.eval(started.complete(()) *> IO.never[ResponseFrame])
      strategy <- PeakEwma.make(List(slow), decay = 10.seconds)
      lb = LoadBalancer(strategy)
      fiber  <- lb(sampleReq).compile.drain.start
      _      <- started.get
      _      <- fiber.cancel
      states <- strategy.peerStates
    yield
      assertEquals(states.size, 1)
      assertEquals(states.head.inFlight, 0L)
      assertEquals(states.head.observed, false)
      assertEquals(states.head.latencyNanos, 0.0)
  }
