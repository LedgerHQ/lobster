// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.ResourceIO
import fs2.concurrent.SignallingRef
import lobster.*
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

class MirrorTest extends RemoteContractSuite:
  protected def contractName: String = "Mirror"
  private val primary                = Fixtures.RemoteMock(1, true)
  private val req                    = Fixtures.someRequest

  private def mirror(shadow: Remote, main: Remote = primary, timeout: FiniteDuration = 30.seconds) =
    Mirror.resource(main, shadow, "test", 1, timeout, Meter.noop[IO])

  protected def wrapRemote(inner: Remote): ResourceIO[Remote] = mirror(Fixtures.RemoteMock(2, true), inner)

  private def target(check: Check)(run: RPCRequest => IO[Unit]): Remote = new Remote:
    val healthCheck                                = check
    def apply(request: RPCRequest): ResponseStream = run(request).thenRespond(ResponseStream.empty)

  test("skip unhealthy shadow and resume with the next batch unchanged") {
    val calls = NonEmptyList.of(Fixtures.mkJrpcRequest("eth_chainId", 9), Fixtures.mkJrpcRequest("eth_blockNumber", 12))
    val next  = req.withBody(RequestBody.multiple(calls)).copy(metadata = Map("key" -> "second"))
    for
      state <- SignallingRef[IO, Boolean](false)
      seen  <- Deferred[IO, RPCRequest]
      shadow = target(state)(r => seen.complete(r).void)
      _ <- mirror(shadow).use { remote =>
        for
          _ <- remote.healthCheck.get.assertEquals(true)
          _ <- remote(req).drain
          _ <- state.set(true)
          _ <- remote(next).drain
          _ <- seen.get.timeout(2.seconds).assertEquals(next)
        yield ()
      }
      _ <- mirror(shadow, Fixtures.RemoteMock(1, false)).use(_.healthCheck.get.assertEquals(false))
    yield ()
  }

  test("only the primary receives the WebSocket session; the next HTTP request can still be copied") {
    WsSession.make().use { session =>
      for
        written <- IO.deferred[Unit]
        ws = req.copy(transport = Transport.Ws(session, written))
        first <- IO.deferred[RPCRequest]
        seen  <- IO.deferred[RPCRequest]
        main   = target(Check.always)(r => first.complete(r).void)
        shadow = target(Check.always)(r => seen.complete(r) *> IO.never)
        _ <- mirror(shadow, main).use { remote =>
          remote(ws).drain *> remote(req).drain *> seen.get.timeout(2.seconds).assertEquals(req)
        }
        _ <- first.tryGet.assertEquals(Some(ws))
      yield ()
    }
  }

  test("a blocked copy never delays primary, queues work or outlives the resource") {
    for
      started  <- Deferred[IO, Unit]
      canceled <- Deferred[IO, Unit]
      count    <- Ref.of[IO, Int](0)
      shadow = target(Check.always)(_ =>
        (count.update(_ + 1) *> started.complete(()) *> IO.never[Unit]).onCancel(canceled.complete(()).void)
      )
      _ <- mirror(shadow)
        .use { remote =>
          val stream = remote(req)
          for
            _ <- count.get.assertEquals(0)
            _ <- stream.drain
            _ <- started.get
            _ <- remote(req).drain.replicateA_(20)
            _ <- canceled.tryGet.assertEquals(None)
          yield ()
        }
        .timeout(3.seconds)
      _ <- canceled.tryGet.assertEquals(Some(()))
      _ <- count.get.assertEquals(1)
    yield ()
  }

  test("release the only slot after a timeout or a failed shadow stream") {
    for
      calls <- Ref.of[IO, Int](0)
      done  <- Deferred[IO, Unit]
      shadow = target(Check.always)(_ =>
        calls.getAndUpdate(_ + 1).flatMap {
          case 0 => IO.never
          case 1 => IO.raiseError(new java.io.IOException("shadow disconnected"))
          case _ => done.complete(()).void
        }
      )
      _ <- mirror(shadow, timeout = 100.millis).use { remote =>
        val send = remote(req).drain *> IO.cede
        send.foreverM.race(done.get).timeout(3.seconds).void
      }
    yield ()
  }
