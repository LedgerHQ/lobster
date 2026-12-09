// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import fs2.Chunk
import fs2.Stream
import munit.CatsEffectSuite
import scala.concurrent.duration.*

class SmartRouterTest extends CatsEffectSuite:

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

  test("SmartRouter.rank prioritizes healthy low-latency peers, excludes down peers, and supports graceful fallback") {
    val slowOk     = Observer.TrafficStats(requests = 10, errors = 0, throttled = 0, p50Ms = 50, p90Ms = 200)
    val fastOk     = Observer.TrafficStats(requests = 10, errors = 0, throttled = 0, p50Ms = 10, p90Ms = 20)
    val highErrors = Observer.TrafficStats(requests = 10, errors = 8, throttled = 0, p50Ms = 10, p90Ms = 20)

    val fast     = stubRemote(_ => Stream.empty)
    val slow     = stubRemote(_ => Stream.empty)
    val degraded = stubRemote(_ => Stream.empty)
    val down     = stubRemote(_ => Stream.empty, Check.never)

    val ranked = SmartRouter.rank(
      Vector(
        (degraded, true, highErrors),
        (down, false, fastOk),
        (slow, true, slowOk),
        (fast, true, fastOk)
      ),
      maxErrorRate = 0.2,
      maxThrottleRate = 0.8,
      gracefulFallback = true
    )
    assertEquals(ranked, Vector(fast, slow))

    val fallback = SmartRouter.rank(
      Vector((down, false, fastOk), (degraded, true, highErrors)),
      maxErrorRate = 0.2,
      maxThrottleRate = 0.8,
      gracefulFallback = true
    )
    assertEquals(fallback, Vector(degraded))
  }

  test("SmartRouter auto-observes peers, demotes failing peer, and fails over to healthy peer") {
    val failing = stubRemote(_ => Stream.emit(errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable"))))
    val healthy = stubRemote(_ => Stream.emit(okFrame("""{"jsonrpc":"2.0","id":1,"result":"from-healthy"}""")))
    val down = stubRemote(_ => Stream.emit(okFrame("""{"jsonrpc":"2.0","id":1,"result":"from-down"}""")), Check.never)

    SmartRouter
      .make(
        List(failing, down, healthy),
        maxErrorRate = 0.2,
        maxAttempts = 2,
        refreshInterval = 20.millis
      )
      .use: router =>
        for
          res <- router(sampleReq).compile.toList.map(fs => new String(fs.flatMap(_.bytes.toArray).toArray, "UTF-8"))
          _   <- IO(assert(res.contains("from-healthy"), s"expected failover to healthy peer, got: $res"))
        yield ()
  }
