// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package cache

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.std.Supervisor
import fs2.Chunk
import fs2.Stream
import munit.CatsEffectSuite
import scala.concurrent.duration.*

class InFlightEntryTest extends CatsEffectSuite:

  private def decodeUtf8(frames: List[ResponseFrame]): String =
    new String(frames.foldLeft(Chunk.empty[Byte])(_ ++ _.bytes).toArray, "UTF-8")

  test("initiator and follower share one producer and both receive full ID-first stream") {
    Supervisor[IO](await = false).use { sup =>
      for
        stored  <- Ref.of[IO, Int](0)
        removed <- Ref.of[IO, Int](0)
        gotHdr  <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        entry   <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
        prefix   = """{"jsonrpc":"2.0","id":1,"result":"""".getBytes("UTF-8")
        hCtx     = Fixtures.idContextOf(prefix, RequestID.Num(1))
        body     = "hello".getBytes("UTF-8")
        suffix   = """"}""".getBytes("UTF-8")
        endCtx   = Fixtures.idContextOf(prefix ++ body ++ suffix, RequestID.Num(1))
        upstream = Stream.emit(ResponseFrame.Header(Chunk.array(prefix), Some(hCtx))) ++
          Stream.exec(gotHdr.complete(()).void *> release.get) ++
          Stream.emit(ResponseFrame.Body(Chunk.array(body))) ++
          Stream.emit(ResponseFrame.BodyEnd(Chunk.array(suffix), Some(endCtx)))
        onRemove = removed.update(_ + 1)
        onStore  = (_: Array[Byte], _: IDContext, _: Option[Chunk[Byte]]) => stored.update(_ + 1)
        _ <- entry.subscribeResource(onRemove).use { _ =>
          for
            _  <- InFlightEntry.runProducer(entry, upstream, sup, onStore, onRemove)
            f1 <- entry.subscribe(RequestID.Num(1), isInitiator = true, IO.unit, Stream.empty).compile.toList.start
            _  <- gotHdr.get
            f2 <- Stream
              .resource(entry.subscribeResource(onRemove))
              .flatMap(_ => entry.subscribe(RequestID.Num(2), isInitiator = false, IO.unit, Stream.empty))
              .compile
              .toList
              .start
            _  <- IO.sleep(20.millis)
            _  <- release.complete(())
            r1 <- f1.joinWithNever
            r2 <- f2.joinWithNever
            s  <- stored.get
            rm <- removed.get
          yield
            assertEquals(decodeUtf8(r1), """{"jsonrpc":"2.0","id":1,"result":"hello"}""")
            assertEquals(decodeUtf8(r2), """{"jsonrpc":"2.0","id":2,"result":"hello"}""")
            assertEquals(s, 1)
            assert(rm >= 1)
        }
      yield ()
    }
  }

  test("disconnecting before TTFB with zero other subscribers cancels producer") {
    Supervisor[IO](await = false).use { sup =>
      for
        canceled <- Deferred[IO, Unit]
        started  <- Deferred[IO, Unit]
        entry    <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
        upstream = Stream.exec(started.complete(()).void *> IO.never.onCancel(canceled.complete(()).void))
        _ <- entry.subscribeResource(IO.unit).use { _ =>
          InFlightEntry.runProducer(entry, upstream, sup, (_, _, _) => IO.unit, IO.unit) *> started.get
        }
        _ <- canceled.get.timeout(2.seconds)
      yield ()
    }
  }

  test("ID-last split across 3 chunks with shouldStore=false delivers cleanly to multiple followers without storing") {
    Supervisor[IO](await = false).use { sup =>
      for
        stored <- Ref.of[IO, Int](0)
        entry  <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = false)
        f0       = """{"jsonrpc":"2.0","result":"ok","i""".getBytes("UTF-8")
        f1       = """d":""".getBytes("UTF-8")
        f2       = """1}""".getBytes("UTF-8")
        endCtx   = Fixtures.idContextOf(f0 ++ f1 ++ f2, RequestID.Num(1))
        upstream = Stream.emits(
          List(
            ResponseFrame.Header(Chunk.array(f0), None),
            ResponseFrame.Body(Chunk.array(f1)),
            ResponseFrame.BodyEnd(Chunk.array(f2), Some(endCtx))
          )
        )
        _ <- entry.subscribeResource(IO.unit).use { _ =>
          for
            _  <- InFlightEntry.runProducer(entry, upstream, sup, (_, _, _) => stored.update(_ + 1), IO.unit)
            r1 <- entry.subscribe(RequestID.Num(1), isInitiator = true, IO.unit, Stream.empty).compile.toList
            r2 <- entry.subscribe(RequestID.Num(2), isInitiator = false, IO.unit, Stream.empty).compile.toList
            r3 <- entry.subscribe(RequestID.Txt("three"), isInitiator = false, IO.unit, Stream.empty).compile.toList
            s  <- stored.get
          yield
            assertEquals(decodeUtf8(r1), """{"jsonrpc":"2.0","result":"ok","id":1}""")
            assertEquals(decodeUtf8(r2), """{"jsonrpc":"2.0","result":"ok","id":2}""")
            assertEquals(decodeUtf8(r3), """{"jsonrpc":"2.0","result":"ok","id":"three"}""")
            assertEquals(s, 0)
        }
      yield ()
    }
  }

  test("upstream error frames reach initiator while follower runs fallback") {
    Supervisor[IO](await = false).use { sup =>
      for
        entry <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
        errFrame = ResponseFrame.lobsterErrorResponse(RequestID.Num(1), JrpcError(-32000, "node err", None))
        fbFrame  = Fixtures.bodyEnd(
          """{"jsonrpc":"2.0","id":2,"result":"fallback"}""".getBytes("UTF-8"),
          RequestID.Num(2)
        )
        _ <- entry.subscribeResource(IO.unit).use { _ =>
          for
            _  <- InFlightEntry.runProducer(entry, Stream.emit(errFrame), sup, (_, _, _) => IO.unit, IO.unit)
            r1 <- entry.subscribe(RequestID.Num(1), isInitiator = true, IO.unit, Stream.empty).compile.toList
            r2 <- entry.subscribe(RequestID.Num(2), isInitiator = false, IO.unit, Stream.emit(fbFrame)).compile.toList
          yield
            assert(r1.exists(_.isError))
            assertEquals(decodeUtf8(r2), """{"jsonrpc":"2.0","id":2,"result":"fallback"}""")
        }
      yield ()
    }
  }
