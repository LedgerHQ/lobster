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

class ObserverTest extends CatsEffectSuite:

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

  test("Observer passively classifies 429 and 5xx without blocking traffic") {
    val config = ObserverConfig(windowTtl = 10.seconds, bucketCount = 10)

    for
      calls <- Ref.of[IO, Int](0)
      mode  <- Ref.of[IO, ResponseFrame](okFrame("""{"jsonrpc":"2.0","id":1,"result":"0x1"}"""))
      child = stubRemote(_ => Stream.eval(calls.update(_ + 1) *> mode.get))
      _ <- Observer.make(child, config).use { obs =>
        for
          // 1) HTTP 429 increments throttleCount
          _  <- mode.set(errorFrame(ErrorSource.UpstreamHttp(429, "Too Many Requests")))
          _  <- obs(sampleReq).compile.drain
          _  <- obs.refreshSnapshot
          h1 <- obs.healthCheck.status
          _  <- IO(assertEquals(h1.trafficSnapshots.head.throttleCount, 1L))
          _  <- IO(assertEquals(h1.trafficSnapshots.head.errorCount, 0L))
          _  <- obs.healthCheck.isUp.map(assertEquals(_, true))

          // 2) Consecutive 503s increment errorCount and still pass through to child (purely passive)
          _     <- mode.set(errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable")))
          _     <- obs(sampleReq).compile.drain
          _     <- obs(sampleReq).compile.drain
          _     <- obs.refreshSnapshot
          h2    <- obs.healthCheck.status
          _     <- IO(assertEquals(h2.trafficSnapshots.head.errorCount, 2L))
          _     <- obs.healthCheck.isUp.map(assertEquals(_, true))
          total <- calls.get
          _     <- IO(assertEquals(total, 3))
        yield ()
      }
    yield ()
  }

  test("Observer expires stale buckets after windowTtl") {
    val config = ObserverConfig(
      windowTtl = 80.millis,
      bucketCount = 4,
      refreshInterval = 20.millis
    )
    val failingChild = stubRemote(_ => Stream.emit(errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable"))))

    Observer.make(failingChild, config).use { obs =>
      for
        _  <- obs(sampleReq).compile.drain
        _  <- obs.refreshSnapshot
        h1 <- obs.healthCheck.status
        _  <- IO(assertEquals(h1.trafficSnapshots.head.errorCount, 1L))

        _  <- IO.sleep(120.millis)
        _  <- obs.refreshSnapshot
        h2 <- obs.healthCheck.status
        _  <- IO(assertEquals(h2.trafficSnapshots.head.total, 0L))
      yield ()
    }
  }

  test("Observer records once per stream with worst outcome (ErrorBodyEnd + stream error)") {
    val config      = ObserverConfig(windowTtl = 10.seconds, bucketCount = 10)
    val brokenChild = stubRemote(_ =>
      Stream.emit(errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable"))) ++
        Stream.raiseError[IO](new RuntimeException("boom"))
    )

    Observer.make(brokenChild, config).use { obs =>
      for
        _ <- obs(sampleReq).compile.drain.attempt
        _ <- obs.refreshSnapshot
        h <- obs.healthCheck.status
        _ <- IO(assertEquals(h.trafficSnapshots.head.total, 1L))
        _ <- IO(assertEquals(h.trafficSnapshots.head.errorCount, 1L))
      yield ()
    }
  }
