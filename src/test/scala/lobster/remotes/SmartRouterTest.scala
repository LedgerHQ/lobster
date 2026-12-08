// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import fs2.Chunk
import fs2.Stream
import munit.CatsEffectSuite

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
      check: Check
  ): Remote =
    new Remote:
      override def apply(req: RPCRequest): Stream[IO, ResponseFrame] = respond(req)
      override val healthCheck: Check                                = check

  test("SmartRouter routes to best-scored peer, fails over to #2 on error, and gracefully falls back") {
    val slowOk     = TrafficStats(requests = 10, errors = 0, throttled = 0, p50Ms = 50, p90Ms = 200)
    val fastOk     = TrafficStats(requests = 10, errors = 0, throttled = 0, p50Ms = 10, p90Ms = 20)
    val highErrors = TrafficStats(requests = 10, errors = 8, throttled = 0, p50Ms = 10, p90Ms = 20)

    val fastButFailing = stubRemote(
      _ => Stream.emit(errorFrame(ErrorSource.UpstreamHttp(503, "Service Unavailable"))),
      Check.constant(Health(up = true, traffic = Some(fastOk)))
    )
    val slowerHealthy = stubRemote(
      _ => Stream.emit(okFrame("""{"jsonrpc":"2.0","id":1,"result":"from-second"}""")),
      Check.constant(Health(up = true, traffic = Some(slowOk)))
    )
    val degraded = stubRemote(
      _ => Stream.emit(okFrame("""{"jsonrpc":"2.0","id":1,"result":"from-degraded"}""")),
      Check.constant(Health(up = true, traffic = Some(highErrors)))
    )
    val downPeer = stubRemote(
      _ => Stream.emit(okFrame("""{"jsonrpc":"2.0","id":1,"result":"from-down"}""")),
      Check.never
    )

    for
      // Best-scored peer (#1 fastButFailing) errors -> SmartRouter fails over to #2 (slowerHealthy)
      res1 <- SmartRouter
        .make(
          List(degraded, downPeer, slowerHealthy, fastButFailing),
          maxErrorRate = 0.2,
          maxAttempts = 2
        )
        .use(router =>
          router(sampleReq).compile.toList.map(fs => new String(fs.flatMap(_.bytes.toArray).toArray, "UTF-8"))
        )
      _ <- IO(assert(res1.contains("from-second"), s"expected failover to #2 ranked peer, got: $res1"))

      // Graceful fallback: when all up peers breach maxErrorRate, best up peer still serves
      res2 <- SmartRouter
        .make(
          List(downPeer, degraded),
          maxErrorRate = 0.2,
          gracefulFallback = true
        )
        .use(degradedOnly =>
          degradedOnly(sampleReq).compile.toList.map(fs => new String(fs.flatMap(_.bytes.toArray).toArray, "UTF-8"))
        )
      _ <- IO(assert(res2.contains("from-degraded"), s"expected graceful fallback to degraded peer, got: $res2"))
    yield ()
  }
