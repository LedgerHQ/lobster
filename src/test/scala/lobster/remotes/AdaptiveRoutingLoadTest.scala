// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.Clock
import cats.effect.IO
import cats.effect.Ref
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import munit.CatsEffectSuite
import scala.concurrent.duration.*

/**
 * High-concurrency load test comparing static Round-Robin vs Peak EWMA P2C + OutlierDetection + Failover.
 */
class AdaptiveRoutingLoadTest extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 2.minutes

  private val sampleReq: RPCRequest =
    RPCRequest(WireBody.Built(RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("eth_blockNumber"), None))))

  private def okFrame(tag: String): ResponseFrame =
    ResponseFrame.BodyEnd(
      Chunk.array(s"""{"jsonrpc":"2.0","id":1,"result":"$tag"}""".getBytes("UTF-8")),
      Some(IDContext(RequestID.Num(1), 0, 0))
    )

  private def error503: ResponseFrame =
    ResponseFrame.ErrorBodyEnd(
      Chunk.array("""{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"503"}}""".getBytes("UTF-8")),
      Some(IDContext(RequestID.Num(1), 0, 0)),
      ErrorContext(ErrorSource.UpstreamHttp(503, "Service Unavailable"), Some(-32603), Some("503"))
    )

  private final case class Node(
      remote: Remote,
      hits: Ref[IO, Int],
      delay: Ref[IO, FiniteDuration],
      failing: Ref[IO, Boolean]
  )

  private def makeNode(tag: String, initialDelay: FiniteDuration): IO[Node] =
    for
      hits    <- Ref.of[IO, Int](0)
      delay   <- Ref.of[IO, FiniteDuration](initialDelay)
      failing <- Ref.of[IO, Boolean](false)
      remote = new Remote:
        override val healthCheck: Check                                = Check.always
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          Stream.eval:
            for
              _    <- hits.update(_ + 1)
              d    <- delay.get
              _    <- IO.sleep(d)
              fail <- failing.get
            yield if fail then error503 else okFrame(tag)
    yield Node(remote, hits, delay, failing)

  private def runBurst(remote: Remote, total: Int, concurrency: Int): IO[(Vector[Long], Int)] =
    Stream
      .range(0, total)
      .parEvalMapUnordered(concurrency): _ =>
        for
          start  <- Clock[IO].monotonic
          frames <- remote(sampleReq).compile.toList
          end    <- Clock[IO].monotonic
          isErr = frames.exists(_.isError)
        yield ((end - start).toMillis, isErr)
      .compile
      .toVector
      .map: results =>
        val latencies = results.map(_._1).sorted
        val errors    = results.count(_._2)
        (latencies, errors)

  private def pct(sorted: Vector[Long], p: Double): Long =
    if sorted.isEmpty then 0L
    else sorted(math.min(sorted.size - 1, ((sorted.size - 1) * p).toInt))

  test("Load test: Peak EWMA + OutlierDetection + Failover under concurrency (latency steering, ejection, recovery)") {
    val totalRequests = 1200
    val concurrency   = 48

    for
      // --- Baseline: Round-Robin with 2 fast nodes (2ms) and 1 slow node (60ms) ---
      rrFast1 <- makeNode("rr-fast-1", 2.millis)
      rrFast2 <- makeNode("rr-fast-2", 2.millis)
      rrSlow  <- makeNode("rr-slow", 60.millis)
      rrLb    <- LoadBalancer.weightedRoundRobin(Map(rrFast1.remote -> 1, rrFast2.remote -> 1, rrSlow.remote -> 1))
      (rrLat, rrErr) <- runBurst(rrLb, totalRequests, concurrency)
      rrHits         <- (rrFast1.hits.get, rrFast2.hits.get, rrSlow.hits.get).tupled

      // --- Adaptive: Peak EWMA + OutlierDetection + Failover(primaryPool, backup) ---
      fast1  <- makeNode("fast-1", 2.millis)
      fast2  <- makeNode("fast-2", 2.millis)
      slow   <- makeNode("slow", 60.millis)
      backup <- makeNode("backup", 5.millis)

      _ <- (
        OutlierDetection.make(
          fast1.remote,
          consecutiveFailures = 5,
          interval = 50.millis,
          baseEjectionTime = 600.millis
        ),
        OutlierDetection.make(
          fast2.remote,
          consecutiveFailures = 5,
          interval = 50.millis,
          baseEjectionTime = 600.millis
        ),
        OutlierDetection.make(slow.remote, consecutiveFailures = 5, interval = 50.millis, baseEjectionTime = 600.millis)
      ).tupled.use: (odFast1, odFast2, odSlow) =>
        for
          ewmaLb <- LoadBalancer.peakEwma(List(odFast1, odFast2, odSlow), decay = 2.seconds, defaultLatency = 5.millis)
          router = Failover(ewmaLb, backup.remote, mode = FailoverHealthMode.Any)

          // Phase 1: Steady state (2 fast, 1 slow)
          (p1Lat, p1Err) <- runBurst(router, totalRequests, concurrency)
          p1Hits         <- (fast1.hits.get, fast2.hits.get, slow.hits.get, backup.hits.get).tupled

          _ <- IO.println(
            s"""
               |=== Phase 1: Latency steering ($totalRequests reqs @ concurrency=$concurrency) ===
               |  RoundRobin : p50=${pct(rrLat, 0.50)}ms p95=${pct(rrLat, 0.95)}ms p99=${pct(
                rrLat,
                0.99
              )}ms errors=$rrErr hits=$rrHits
               |  PeakEWMA   : p50=${pct(p1Lat, 0.50)}ms p95=${pct(p1Lat, 0.95)}ms p99=${pct(
                p1Lat,
                0.99
              )}ms errors=$p1Err hits=$p1Hits
               |""".stripMargin
          )
          _ <- IO(assertEquals(p1Err, 0))
          _ <- IO(
            assert(
              p1Hits._3 < rrHits._3 / 2,
              s"PeakEWMA slow hits (${p1Hits._3}) should be < half of RR (${rrHits._3})"
            )
          )
          _ <- IO(
            assert(
              pct(p1Lat, 0.95) < pct(rrLat, 0.95),
              s"PeakEWMA p95 (${pct(p1Lat, 0.95)}ms) should beat RR (${pct(rrLat, 0.95)}ms)"
            )
          )

          // Phase 2: Fault injection — fast2 starts returning 503
          _              <- (fast1.hits.set(0), fast2.hits.set(0), slow.hits.set(0), backup.hits.set(0)).tupled
          _              <- fast2.failing.set(true)
          (p2Lat, p2Err) <- runBurst(router, 600, concurrency)
          p2Hits         <- (fast1.hits.get, fast2.hits.get, slow.hits.get, backup.hits.get).tupled
          fast2Healthy   <- odFast2.healthCheck.get

          _ <- IO.println(
            s"""=== Phase 2: Fault injection on fast-2 (600 reqs @ concurrency=$concurrency) ===
               |  PeakEWMA+OD: p50=${pct(p2Lat, 0.50)}ms p95=${pct(
                p2Lat,
                0.95
              )}ms clientErrors=$p2Err fast2Healthy=$fast2Healthy hits=$p2Hits
               |""".stripMargin
          )
          _ <- IO(assertEquals(p2Err, 0, "Failover must absorb transient 503s before ejection"))
          _ <- IO(assertEquals(fast2Healthy, false, "OutlierDetection must eject failing fast-2"))
          _ <- IO(assert(p2Hits._2 < 60, s"ejected fast-2 should receive minimal traffic, got ${p2Hits._2}"))

          // Phase 3: Recovery — fast2 heals, ejection window expires, traffic resumes
          _              <- fast2.failing.set(false)
          _              <- IO.sleep(700.millis)
          _              <- (fast1.hits.set(0), fast2.hits.set(0), slow.hits.set(0), backup.hits.set(0)).tupled
          (p3Lat, p3Err) <- runBurst(router, 600, concurrency)
          p3Hits         <- (fast1.hits.get, fast2.hits.get, slow.hits.get, backup.hits.get).tupled
          fast2Recovered <- odFast2.healthCheck.get

          _ <- IO.println(
            s"""=== Phase 3: Recovery after ejection expires (600 reqs @ concurrency=$concurrency) ===
               |  PeakEWMA+OD: p50=${pct(p3Lat, 0.50)}ms p95=${pct(
                p3Lat,
                0.95
              )}ms clientErrors=$p3Err fast2Recovered=$fast2Recovered hits=$p3Hits
               |""".stripMargin
          )
          _ <- IO(assertEquals(p3Err, 0))
          _ <- IO(assertEquals(fast2Recovered, true))
          _ <- IO(assert(p3Hits._2 > 100, s"recovered fast-2 should resume serving traffic, got ${p3Hits._2}"))
        yield ()
    yield ()
  }
