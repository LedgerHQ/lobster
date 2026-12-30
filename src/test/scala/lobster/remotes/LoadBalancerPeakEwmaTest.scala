// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import fs2.Chunk
import fs2.Stream
import lobster.response.ResponseStream.RequestOutcome
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.client.Client
import org.http4s.implicits.*
import scala.concurrent.duration.*

class LoadBalancerPeakEwmaTest extends CatsEffectSuite:

  private val sampleReq: RPCRequest =
    RPCRequest(WireBody.Built(RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("eth_blockNumber"), None))))

  private def okFrame(tag: String): ResponseFrame =
    ResponseFrame.BodyEnd(
      Chunk.array(s"""{"jsonrpc":"2.0","id":1,"result":"$tag"}""".getBytes("UTF-8")),
      IDContext(RequestID.Num(1), 0, 0)
    )

  private def timedRemote(tag: String, delay: FiniteDuration, hits: Ref[IO, Int], check: Check = Check.always): Remote =
    new Remote:
      override val healthCheck: Check                     = check
      override def apply(req: RPCRequest): ResponseStream = TestStream:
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
      override val healthCheck: Check                     = Check.always
      override def apply(req: RPCRequest): ResponseStream = ResponseStream.empty
    for
      stateRef <- Ref.of[IO, PeakEwma.PeerState](PeakEwma.PeerState(0L, 0.0, 0L, observed = false))
      peer = new PeakEwma.ObservedPeer(dummy, stateRef)
      _ <- peer.acquire *> peer.acquire
      // Fiber B finishes later at t = 10s with a 500ms spike
      _ <- peer.release(
        RequestOutcome.Succeeded(500.millis),
        nowNanos = 10.seconds.toNanos,
        decayNanos = decayNs
      )
      // Preempted Fiber A finishes with an older timestamp t = 2s and a fast 5ms latency
      _ <- peer.release(
        RequestOutcome.Succeeded(5.millis),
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
      override val healthCheck: Check                     = Check.always
      override def apply(req: RPCRequest): ResponseStream = ResponseStream.empty
    for
      stateRef <- Ref.of[IO, PeakEwma.PeerState](PeakEwma.PeerState(0L, 0.0, 0L, observed = false))
      peer = new PeakEwma.ObservedPeer(dummy, stateRef)
      _ <- peer.acquire
      _ <- peer.release(
        RequestOutcome.Succeeded(500.millis),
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

  test("PeakEwma penalizes an empty store read but accepts a silent write") {
    val store = new Remote:
      override val healthCheck: Check            = Check.always
      def apply(req: RPCRequest): ResponseStream = ResponseStream.empty
    val entry = Store.Entry("""{"id":1,"result":1}""".getBytes("UTF-8"), (1, 7))
    val read  = sampleReq.copy(store = Some(StoreCall("cache")))
    val write = sampleReq.copy(store = Some(StoreCall("cache", Some(StoredResponse(entry, 1.minute.fromNow)))))
    val decay = 10.seconds
    for
      strategy <- PeakEwma.make(List(store), decay)
      lb = new LoadBalancer(strategy)
      _          <- lb(write).drain
      afterWrite <- strategy.peerStates.map(_.head)
      _          <- lb(read).drain
      afterRead  <- strategy.peerStates.map(_.head)
    yield
      assertEquals(afterWrite.inFlight, 0L)
      assert(afterWrite.latencyNanos < decay.toNanos.toDouble)
      assert(afterRead.latencyNanos >= decay.toNanos.toDouble)
  }

  test("LoadBalancer.peakEwma ignores latency for JSON-RPC errors matched by custom isFailure predicate") {
    val rateLimitFrame = ResponseFrame.ErrorBodyEnd(
      Chunk.array("""{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"rate limit"}}""".getBytes("UTF-8")),
      IDContext(RequestID.Num(1), 0, 0),
      ErrorContext(ErrorSource.Node, Some(-32005), Some("rate limit"))
    )
    for
      failSlow <- Ref.of[IO, Boolean](false)
      slow = new Remote:
        override val healthCheck: Check                     = Check.always
        override def apply(req: RPCRequest): ResponseStream = TestStream:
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
      // Fast JSON-RPC -32005 error must penalize latency (at least decayNanos) rather than looking fast
      _     <- failSlow.set(true)
      _     <- lb(sampleReq).compile.drain.replicateA_(5)
      after <- strategy.peerStates.map(_.head)
      _     <- IO(
        assert(
          after.latencyNanos >= 10.seconds.toNanos.toDouble,
          s"expected penalty latency, got ${after.latencyNanos}"
        )
      )
      _ <- IO(assert(after.latencyNanos > before.latencyNanos))
    yield ()
  }

  test("TOML config parses LoadBalancer PeakEwma strategy without weights and rejects weights or non-positive decay") {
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
        |name = "default"
        |strategy = { type = "WeightedRoundRobin" }
        |remotes = [{ remote = "n1", weight = 1 }, { remote = "n2", weight = 1 }]
        |
        |[remote.backends.pool_ewma]
        |type = "LoadBalancer"
        |name = "adaptive"
        |strategy = { type = "PeakEwma", decay = "5s", nonErrorHttpStatusCodes = [429], jrpcErrorCodes = [-32005, -32603] }
        |remotes = ["n1", "n2"]
        |
        |[remote.frontends.main]
        |httpPath = "/rpc"
        |remote = "pool_ewma"
        |""".stripMargin

    val desc = lobster.config.parse(toml).fold(e => fail(s"parse failed: $e"), identity)
    desc.remote.backends("pool_default") match
      case lobster.desc.RemoteDesc.LoadBalancer(
            "default",
            lobster.desc.LoadBalancerStrategyDesc.WeightedRoundRobin(remotes)
          ) =>
        assertEquals(remotes.size, 2)
      case other => fail(s"unexpected: $other")

    desc.remote.backends("pool_ewma") match
      case lobster.desc.RemoteDesc.LoadBalancer("adaptive", strat: lobster.desc.LoadBalancerStrategyDesc.PeakEwma) =>
        assertEquals(strat.remotes, List(lobster.desc.RemoteDesc.Ref("n1"), lobster.desc.RemoteDesc.Ref("n2")))
        assertEquals(strat.decay, 5.seconds)
        assertEquals(strat.nonErrorHttpStatusCodes, List(429))
        assertEquals(strat.jrpcErrorCodes, List(-32005, -32603))
        val pred = ErrorContext.failurePredicate(strat.nonErrorHttpStatusCodes.toSet, strat.jrpcErrorCodes.toSet)
        assertEquals(pred(ErrorContext(ErrorSource.UpstreamHttp(429, "Too Many Requests"))), false)
        assertEquals(pred(ErrorContext(ErrorSource.UpstreamHttp(401, "Unauthorized"))), true)
        assertEquals(pred(ErrorContext(ErrorSource.UpstreamHttp(403, "Forbidden"))), true)
        assertEquals(pred(ErrorContext(ErrorSource.UpstreamHttp(400, "Bad Request"))), true)
        assertEquals(pred(ErrorContext(ErrorSource.UpstreamHttp(503, "Service Unavailable"))), true)
        assertEquals(pred(ErrorContext(ErrorSource.Node, Some(-32005))), true)
        assertEquals(pred(ErrorContext(ErrorSource.Node, Some(-32000))), false)
        // JSON-RPC error codes are still honored even when the HTTP status is excluded via nonErrorHttpStatusCodes
        assertEquals(pred(ErrorContext(ErrorSource.UpstreamHttp(429, "Too Many Requests"), Some(-32005))), true)
        assertEquals(pred(ErrorContext(ErrorSource.UpstreamHttp(429, "Too Many Requests"), Some(-32000))), false)
      case other => fail(s"unexpected: $other")

    val invalidWeighted =
      """
        |[remote.backends.n1]
        |type = "HttpEndpoint"
        |name = "n1"
        |uri = "http://n1.local"
        |
        |[remote.backends.pool_ewma]
        |type = "LoadBalancer"
        |name = "adaptive"
        |strategy = { type = "PeakEwma", decay = "5s" }
        |remotes = [{ remote = "n1", weight = 50 }]
        |
        |[remote.frontends.main]
        |httpPath = "/rpc"
        |remote = "pool_ewma"
        |""".stripMargin
    assert(lobster.config.parse(invalidWeighted).isLeft)

    val invalidInlineWeighted =
      """
        |[remote.backends.pool_ewma]
        |type = "LoadBalancer"
        |name = "adaptive"
        |strategy = { type = "PeakEwma", decay = "5s" }
        |remotes = [{ type = "Deny", name = "blocked", weight = 50 }]
        |
        |[remote.frontends.main]
        |httpPath = "/rpc"
        |remote = "pool_ewma"
        |""".stripMargin
    assert(lobster.config.parse(invalidInlineWeighted).isLeft)

    val invalidDecay =
      """
        |[remote.backends.n1]
        |type = "HttpEndpoint"
        |name = "n1"
        |uri = "http://n1.local"
        |
        |[remote.backends.pool_ewma]
        |type = "LoadBalancer"
        |name = "adaptive"
        |strategy = { type = "PeakEwma", decay = "0s" }
        |remotes = ["n1"]
        |
        |[remote.frontends.main]
        |httpPath = "/rpc"
        |remote = "pool_ewma"
        |""".stripMargin
    assert(lobster.config.parse(invalidDecay).isLeft)

    val missingStrategy =
      """
        |[remote.backends.n1]
        |type = "HttpEndpoint"
        |name = "n1"
        |uri = "http://n1.local"
        |
        |[remote.backends.pool]
        |type = "LoadBalancer"
        |name = "pool"
        |remotes = [{ remote = "n1", weight = 1 }]
        |
        |[remote.frontends.main]
        |httpPath = "/rpc"
        |remote = "pool"
        |""".stripMargin
    assert(lobster.config.parse(missingStrategy).isLeft)
  }

  test("failed cold probe does not leave peer at zero cost and starve healthy peers") {
    for
      healthyCount <- Ref.of[IO, Int](0)
      brokenCount  <- Ref.of[IO, Int](0)
      healthy = timedRemote("healthy", 5.millis, healthyCount)
      broken  = new Remote:
        override val healthCheck: Check                     = Check.always
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream.eval(
            brokenCount
              .update(_ + 1)
              .as(
                ResponseFrame.ErrorBodyEnd(
                  Chunk.empty,
                  IDContext.Absent,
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
      _       <- peer.acquire
      _       <- peer.release(RequestOutcome.Succeeded(5.millis), nowNanos = t0, decayNanos = 1_000_000_000.0)
      st1     <- ref.get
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
        override val healthCheck: Check                     = Check.always
        override def apply(req: RPCRequest): ResponseStream = TestStream:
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

  test("already-observed fast-failing peer is penalized instead of decaying to zero and winning duels") {
    for
      healthyHits <- Ref.of[IO, Int](0)
      flakyHits   <- Ref.of[IO, Int](0)
      flakyFail   <- Ref.of[IO, Boolean](false)
      healthy = timedRemote("healthy", 5.millis, healthyHits)
      flaky   = new Remote:
        override val healthCheck: Check                     = Check.always
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream.eval(
            flakyHits.update(_ + 1) *> flakyFail.get.map:
              case true =>
                ResponseFrame.ErrorBodyEnd(
                  Chunk.empty,
                  IDContext.Absent,
                  ErrorContext(ErrorSource.UpstreamHttp(503, "Service Unavailable"))
                )
              case false => okFrame("flaky")
          )
      lb <- LoadBalancer.peakEwma(List(healthy, flaky), decay = 10.seconds)
      // Warm up both peers while healthy so both are observed (flaky is faster at 0ms vs 5ms)
      _ <- lb(sampleReq).compile.drain.replicateA_(6)
      // Now flaky starts failing fast with 503
      _ <- flakyFail.set(true)
      _ <- healthyHits.set(0)
      _ <- flakyHits.set(0)
      _ <- lb(sampleReq).compile.drain.replicateA_(20)
      h <- healthyHits.get
      f <- flakyHits.get
    yield
      assert(h >= 18, s"healthy peer should receive almost all traffic after warm peer fails, got healthy=$h flaky=$f")
      assert(f <= 2, s"fast-failing warm peer should be penalized immediately, got healthy=$h flaky=$f")
  }

  test("inFlight concurrency steers requests away from busy peer and resets cleanly") {
    for
      peer1Started <- Deferred[IO, Unit]
      peer1Release <- Deferred[IO, Unit]
      peer2Healthy <- fs2.concurrent.SignallingRef[IO, Boolean](false)
      peer2Hits    <- Ref.of[IO, Int](0)
      peer1 = new Remote:
        override val healthCheck: Check                     = Check.always
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream.eval(peer1Started.complete(()) *> peer1Release.get.as(okFrame("p1")))
      peer2 = timedRemote("p2", 0.millis, peer2Hits, check = peer2Healthy)
      strategy <- PeakEwma.make(List(peer1, peer2), decay = 10.seconds)
      lb = LoadBalancer(strategy)
      // Start a blocked request guaranteed to land on peer1 (peer2 is initially unhealthy)
      fiber  <- lb(sampleReq).compile.drain.start
      _      <- peer1Started.get
      states <- strategy.peerStates
      // Enable peer2: while peer1 has 1 in-flight request, all concurrent requests must steer to idle peer2
      _          <- peer2Healthy.set(true)
      _          <- lb(sampleReq).compile.drain.replicateA_(5)
      p2During   <- peer2Hits.get
      _          <- peer1Release.complete(())
      _          <- fiber.joinWithNever
      afterState <- strategy.peerStates
    yield
      assertEquals(states.head.inFlight, 1L)
      assertEquals(p2During, 5, "all concurrent requests should steer to idle peer2 while peer1 is busy")
      assertEquals(afterState.map(_.inFlight), Vector(0L, 0L))
  }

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

  test("PeakEwma measures TTFB so slow downstream consumption does not inflate peer latency") {
    val fastUpstream = new Remote:
      override val healthCheck: Check                     = Check.always
      override def apply(req: RPCRequest): ResponseStream = TestStream:
        Stream.emit(
          ResponseFrame.Header(
            Chunk.array("""{"jsonrpc":"2.0","id":1,"result":"""".getBytes("UTF-8")),
            IDContext.Pending
          )
        ) ++
          Stream.emit(okFrame("ok"))

    for
      strategy <- PeakEwma.make(List(fastUpstream), decay = 10.seconds)
      lb = LoadBalancer(strategy)
      // Simulate a slow downstream consumer pausing 150ms per frame (~300ms total)
      t0    <- cats.effect.Clock[IO].monotonic
      _     <- lb(sampleReq).testFrames.evalTap(_ => IO.sleep(150.millis)).compile.drain
      t1    <- cats.effect.Clock[IO].monotonic
      state <- strategy.peerStates.map(_.head)
    yield
      val totalNs = (t1 - t0).toNanos.toDouble
      assert(
        state.latencyNanos < totalNs - 200.millis.toNanos.toDouble,
        s"TTFB (${state.latencyNanos / 1e6}ms) should exclude slow downstream consumption (total=${totalNs / 1e6}ms)"
      )
  }
