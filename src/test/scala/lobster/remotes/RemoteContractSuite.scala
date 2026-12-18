// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import io.circe.parser.parse
import java.io.IOException
import java.nio.charset.StandardCharsets.UTF_8
import lobster.*
import munit.CatsEffectSuite
import scala.concurrent.duration.*

/**
 * Reusable adversarial contract suite for [[Remote]] wrappers.
 *
 * Mix into a `CatsEffectSuite` and provide [[wrapRemote]] to mechanically verify:
 *   - blocking upstream is cancelable on external fiber cancellation (no accidental uncancelable mask);
 *   - mid-stream upstream error propagates without hanging;
 *   - single and multi-item batch requests preserve valid JSON responses for every requested ID;
 *   - concurrent multi-fiber stress (mixed batches + early cancels) completes without deadlock;
 *   - `healthCheck` completes cleanly.
 */
trait RemoteContractSuite extends CatsEffectSuite:

  protected def contractName: String
  protected def wrapRemote(inner: Remote): Resource[IO, Remote]

  private def okRemote(reverseBatch: Boolean = false): Remote = new Remote:
    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      val items = if reverseBatch then req.body.toList.reverse else req.body.toList
      Stream.emits(items.map { wr =>
        val idStr = wr.id match
          case RequestID.Num(n) => n.toString
          case RequestID.Txt(s) => s""""$s""""
        val bytes = s"""{"jsonrpc":"2.0","id":$idStr,"result":"ok-${wr.method.value}"}""".getBytes(UTF_8)
        Fixtures.bodyEnd(bytes, wr.id)
      })
    override val healthCheck: Check = Check(true)

  private def singleReq(method: String = "eth_blockNumber", id: Int = 1): RPCRequest =
    RPCRequest(body = WireBody.Built(RequestBody.single(Fixtures.mkJrpcRequest(method, id))))

  private def batchReq(ids: NonEmptyList[Int], method: String = "eth_blockNumber"): RPCRequest =
    RPCRequest(body = WireBody.Built(RequestBody.multiple(ids.map(id => Fixtures.mkJrpcRequest(method, id)))))

  test(s"[$contractName] contract: blocking upstream cancels cleanly on external fiber cancellation") {
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      blockingInner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val hdrBytes = """{"jsonrpc":"2.0","id":1,"result":""".getBytes(UTF_8)
          val hdr = ResponseFrame.Header(Chunk.array(hdrBytes), Some(Fixtures.idContextOf(hdrBytes, RequestID.Num(1))))
          Stream.emit(hdr) ++ Stream.exec(started.complete(()) *> release.get)
        override val healthCheck: Check = Check(true)
      _ <- wrapRemote(blockingInner).use { remote =>
        for
          fib       <- remote(singleReq()).compile.drain.start
          _         <- started.get.timeout(2.seconds)
          cancelFib <- fib.cancel.start
          _         <- cancelFib.joinWithNever.timeout(2.seconds).guarantee(release.complete(()).void)
        yield ()
      }
    yield ()
  }

  test(s"[$contractName] contract: mid-stream upstream error propagates without hanging") {
    val boom         = new IOException("upstream reset")
    val failingInner = new Remote:
      override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
        val hdrBytes = """{"jsonrpc":"2.0","id":1,"result":""".getBytes(UTF_8)
        val hdr = ResponseFrame.Header(Chunk.array(hdrBytes), Some(Fixtures.idContextOf(hdrBytes, RequestID.Num(1))))
        Stream.emit(hdr) ++ Stream.raiseError[IO](boom)
      override val healthCheck: Check = Check(true)

    wrapRemote(failingInner).use { remote =>
      remote(singleReq()).compile.drain.attempt.timeout(2.seconds).map { res =>
        assert(res.isLeft, s"expected upstream error to propagate, got $res")
      }
    }
  }

  test(s"[$contractName] contract: single and out-of-order batch preserve valid JSON for all IDs") {
    wrapRemote(okRemote(reverseBatch = true)).use { remote =>
      for
        sFrames <- remote(singleReq(method = "eth_blockNumber", id = 7)).compile.toList.timeout(2.seconds)
        bFrames <- remote(batchReq(NonEmptyList.of(1, 2, 3), method = "eth_chainId")).compile.toList.timeout(2.seconds)
      yield
        val sJson = new String(Chunk.concat(sFrames.map(_.bytes)).toArray, UTF_8)
        assert(parse(sJson).isRight, s"invalid single JSON: $sJson")
        val ids = bFrames.collect { case e: ResponseFrame.BodyEnd =>
          val str  = new String(e.bytes.toArray, UTF_8)
          val json = parse(str).fold(err => fail(s"invalid batch item JSON: $str ($err)"), identity)
          json.hcursor.downField("id").as[Int].fold(err => fail(s"missing/invalid id in $str ($err)"), identity)
        }
        assertEquals(ids.sorted, List(1, 2, 3))
    }
  }

  test(s"[$contractName] contract: concurrent multi-fiber stress completes without deadlock") {
    wrapRemote(okRemote(reverseBatch = false)).use { remote =>
      val workers = (0 until 20).toList.map { i =>
        val req =
          if i % 2 == 0 then singleReq(id = i + 1)
          else batchReq(NonEmptyList.of(i * 10 + 1, i * 10 + 2))
        val run =
          if i % 5 == 0 then remote(req).take(1).compile.drain
          else remote(req).compile.drain
        IO.cede.replicateA_(i % 3) *> run
      }
      workers.parSequence_.timeout(5.seconds)
    }
  }

  test(s"[$contractName] contract: healthCheck returns cleanly") {
    wrapRemote(okRemote()).use { remote =>
      remote.healthCheck.get.timeout(2.seconds).map(assert(_))
    }
  }
