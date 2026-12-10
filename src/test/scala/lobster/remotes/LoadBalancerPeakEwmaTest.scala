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
      lb <- LoadBalancer.peakEwma(List(fast, slow, down), decay = 10.seconds, defaultLatency = 5.millis)
      _  <- lb(sampleReq).compile.drain.replicateA_(20)
      f  <- fastHits.get
      s  <- slowHits.get
      d  <- downHits.get
      _  <- IO(assertEquals(d, 0, "unhealthy peer must never be selected"))
      _  <- IO(assert(f > s, s"expected fast peer ($f) to receive more traffic than slow peer ($s)"))
    yield ()
  }

  test("LoadBalancer.peakEwma decays unobserved peers below defaultLatency so they are not starved") {
    for
      slowerHits <- Ref.of[IO, Int](0)
      fasterHits <- Ref.of[IO, Int](0)
      slower = timedRemote("slower", 10.millis, slowerHits)
      faster = timedRemote("faster", 1.millis, fasterHits)
      lb <- LoadBalancer.peakEwma(List(slower, faster), decay = 40.millis, defaultLatency = 30.millis)
      _  <- (lb(sampleReq).compile.drain *> IO.sleep(10.millis)).replicateA_(15)
      sh <- slowerHits.get
      fh <- fasterHits.get
      _  <- IO(assert(fh > 0, s"unobserved faster peer must not starve (faster=$fh, slower=$sh)"))
      _  <- IO(assert(fh >= sh, s"faster peer ($fh) should receive at least as much traffic as slower ($sh)"))
    yield ()
  }
