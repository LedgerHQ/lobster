// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package cache

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.std.Supervisor
import cats.syntax.all.*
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
        stored         <- Ref.of[IO, Int](0)
        removed        <- Ref.of[IO, Int](0)
        gotHdr         <- Deferred[IO, Unit]
        followerGotHdr <- Deferred[IO, Unit]
        release        <- Deferred[IO, Unit]
        entry          <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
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
              .flatMap(_ =>
                entry.subscribe(RequestID.Num(2), isInitiator = false, followerGotHdr.complete(()).void, Stream.empty)
              )
              .compile
              .toList
              .start
            _  <- followerGotHdr.get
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

  test("leader disconnect before TTFB when a follower is attached keeps producer alive and follower finishes") {
    Supervisor[IO](await = false).use { sup =>
      for
        started  <- Deferred[IO, Unit]
        release  <- Deferred[IO, Unit]
        canceled <- Ref.of[IO, Boolean](false)
        stored   <- Ref.of[IO, Int](0)
        entry    <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
        bytes    = """{"jsonrpc":"2.0","id":1,"result":"ok"}""".getBytes("UTF-8")
        upstream = Stream.exec(
          started.complete(()).void *> release.get.onCancel(canceled.set(true))
        ) ++ Stream.emit(Fixtures.bodyEnd(bytes, RequestID.Num(1)))
        res <- entry.subscribeResource(IO.unit).use { acquiredFollower =>
          assert(acquiredFollower)
          for
            // Initiator acquires, starts producer, waits until producer starts, then disconnects before TTFB!
            _ <- entry.subscribeResource(IO.unit).use { _ =>
              InFlightEntry.runProducer(entry, upstream, sup, (_, _, _) => stored.update(_ + 1), IO.unit) *> started.get
            }
            // Release upstream now that initiator is gone but follower is still attached
            _         <- release.complete(())
            rFollower <- entry
              .subscribe(RequestID.Num(2), isInitiator = false, IO.unit, Stream.empty)
              .compile
              .toList
              .timeout(2.seconds)
            wasCanceled <- canceled.get
            s           <- stored.get
          yield
            assert(!wasCanceled, "producer must not be canceled while follower is attached")
            assertEquals(decodeUtf8(rFollower), """{"jsonrpc":"2.0","id":2,"result":"ok"}""")
            assertEquals(s, 1)
        }
      yield res
    }
  }

  test("unpulled subscriber Resource cancellation releases subscriber count cleanly") {
    Supervisor[IO](await = false).use { sup =>
      for
        started  <- Deferred[IO, Unit]
        canceled <- Deferred[IO, Unit]
        entry    <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
        upstream = Stream.exec(started.complete(()).void *> IO.never.onCancel(canceled.complete(()).void))
        _ <- entry.subscribeResource(IO.unit).use { _ =>
          for
            _ <- InFlightEntry.runProducer(entry, upstream, sup, (_, _, _) => IO.unit, IO.unit)
            _ <- started.get
            // Follower acquires resource and closes it without ever pulling subscribe()
            _ <- entry.subscribeResource(IO.unit).use(acq => IO(assert(acq)))
          yield ()
        }
        // Now initiator's resource also closed -> subscriber count must be 0 -> producer canceled!
        _ <- canceled.get.timeout(2.seconds)
      yield ()
    }
  }

  test("upstream stream terminating mid-object without BodyEnd raises IOException for initiator") {
    Supervisor[IO](await = false).use { sup =>
      for
        entry <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
        prefix   = """{"jsonrpc":"2.0","id":1,"result":"""".getBytes("UTF-8")
        hCtx     = Fixtures.idContextOf(prefix, RequestID.Num(1))
        upstream = Stream(
          ResponseFrame.Header(Chunk.array(prefix), Some(hCtx)),
          ResponseFrame.Body(Chunk.array("partial".getBytes("UTF-8")))
        )
        _ <- entry.subscribeResource(IO.unit).use { _ =>
          for
            _   <- InFlightEntry.runProducer(entry, upstream, sup, (_, _, _) => IO.unit, IO.unit)
            res <- entry.subscribe(RequestID.Num(1), isInitiator = true, IO.unit, Stream.empty).compile.toList.attempt
          yield res match
            case Left(_: java.io.IOException) => ()
            case other                        => fail(s"expected IOException on truncated upstream, got $other")
        }
      yield ()
    }
  }

  test("upstream stream terminating empty (0 frames) raises IOException for initiator and follower falls back") {
    Supervisor[IO](await = false).use { sup =>
      for
        entry <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
        fbBytes  = """{"jsonrpc":"2.0","id":2,"result":"fb"}""".getBytes("UTF-8")
        fbStream = Stream.emit(Fixtures.bodyEnd(fbBytes, RequestID.Num(2)))
        _ <- entry.subscribeResource(IO.unit).use { _ =>
          for
            _    <- InFlightEntry.runProducer(entry, Stream.empty, sup, (_, _, _) => IO.unit, IO.unit)
            rIni <- entry.subscribe(RequestID.Num(1), isInitiator = true, IO.unit, Stream.empty).compile.toList.attempt
            rFol <- entry.subscribe(RequestID.Num(2), isInitiator = false, IO.unit, fbStream).compile.toList
          yield
            rIni match
              case Left(_: java.io.IOException) => ()
              case other                        => fail(s"expected IOException on empty upstream, got $other")
            assertEquals(decodeUtf8(rFol), """{"jsonrpc":"2.0","id":2,"result":"fb"}""")
        }
      yield ()
    }
  }

  test("oversized Header, Body, and BodyEnd (> maxBytes) deliver without truncation and skip store") {
    def runCase(name: String, maxBytes: Long, framesOf: RequestID => List[ResponseFrame]): IO[Unit] =
      Supervisor[IO](await = false).use { sup =>
        for
          stored  <- Ref.of[IO, Int](0)
          removed <- Ref.of[IO, Int](0)
          release <- Deferred[IO, Unit]
          entry   <- InFlightEntry.create(RequestID.Num(1), maxBytes = maxBytes, shouldStore = true)
          upstream = Stream.exec(release.get) ++ Stream.emits(framesOf(RequestID.Num(1)))
          _ <- (entry.subscribeResource(removed.update(_ + 1)), entry.subscribeResource(removed.update(_ + 1))).tupled
            .use { case (acq1, acq2) =>
              assert(acq1 && acq2, s"$name: both subscribers should acquire")
              for
                _ <- InFlightEntry.runProducer(
                  entry,
                  upstream,
                  sup,
                  (_, _, _) => stored.update(_ + 1),
                  removed.update(_ + 1)
                )
                f1 <- entry.subscribe(RequestID.Num(1), isInitiator = true, IO.unit, Stream.empty).compile.toList.start
                f2 <- entry.subscribe(RequestID.Num(2), isInitiator = false, IO.unit, Stream.empty).compile.toList.start
                _  <- release.complete(())
                r1 <- f1.joinWithNever
                r2 <- f2.joinWithNever
                s  <- stored.get
                rm <- removed.get
              yield
                assertEquals(s, 0, s"$name: must not store oversized response")
                assert(rm >= 1, s"$name: must remove oversized entry")
                val s1 = decodeUtf8(r1)
                val s2 = decodeUtf8(r2)
                assert(io.circe.parser.parse(s1).isRight, s"$name: initiator JSON invalid: $s1")
                assert(io.circe.parser.parse(s2).isRight, s"$name: follower JSON invalid: $s2")
                assert(s1.contains(""""id":1"""), s"$name: initiator missing id:1: $s1")
                assert(s2.contains(""""id":2"""), s"$name: follower missing id:2: $s2")
            }
        yield ()
      }

    // Header oversized (ID-first & ID-last)
    val bigHeaderFirst: RequestID => List[ResponseFrame] = id =>
      val h    = s"""{"jsonrpc":"2.0","id":1,"result":"${"a" * 80}""".getBytes("UTF-8")
      val e    = """"}""".getBytes("UTF-8")
      val hCtx = Fixtures.idContextOf(h, id)
      val eCtx = Fixtures.idContextOf(h ++ e, id)
      List(ResponseFrame.Header(Chunk.array(h), Some(hCtx)), ResponseFrame.BodyEnd(Chunk.array(e), Some(eCtx)))

    val bigHeaderLast: RequestID => List[ResponseFrame] = id =>
      val h    = s"""{"jsonrpc":"2.0","result":"${"a" * 80}",""".getBytes("UTF-8")
      val e    = """"id":1}""".getBytes("UTF-8")
      val eCtx = Fixtures.idContextOf(h ++ e, id)
      List(ResponseFrame.Header(Chunk.array(h), None), ResponseFrame.BodyEnd(Chunk.array(e), Some(eCtx)))

    // Body oversized (ID-first & ID-last)
    val bigBodyFirst: RequestID => List[ResponseFrame] = id =>
      val h    = """{"jsonrpc":"2.0","id":1,"result":"""".getBytes("UTF-8")
      val b    = ("b" * 80).getBytes("UTF-8")
      val e    = """"}""".getBytes("UTF-8")
      val hCtx = Fixtures.idContextOf(h, id)
      val eCtx = Fixtures.idContextOf(h ++ b ++ e, id)
      List(
        ResponseFrame.Header(Chunk.array(h), Some(hCtx)),
        ResponseFrame.Body(Chunk.array(b)),
        ResponseFrame.BodyEnd(Chunk.array(e), Some(eCtx))
      )

    val bigBodyLast: RequestID => List[ResponseFrame] = id =>
      val h    = """{"jsonrpc":"2.0","result":"""".getBytes("UTF-8")
      val b    = ("b" * 80).getBytes("UTF-8")
      val e    = """","id":1}""".getBytes("UTF-8")
      val eCtx = Fixtures.idContextOf(h ++ b ++ e, id)
      List(
        ResponseFrame.Header(Chunk.array(h), None),
        ResponseFrame.Body(Chunk.array(b)),
        ResponseFrame.BodyEnd(Chunk.array(e), Some(eCtx))
      )

    // BodyEnd oversized (ID-first & ID-last)
    val bigEndFirst: RequestID => List[ResponseFrame] = id =>
      val h    = """{"jsonrpc":"2.0","id":1,"result":"""".getBytes("UTF-8")
      val e    = s"""${"c" * 80}"}""".getBytes("UTF-8")
      val hCtx = Fixtures.idContextOf(h, id)
      val eCtx = Fixtures.idContextOf(h ++ e, id)
      List(ResponseFrame.Header(Chunk.array(h), Some(hCtx)), ResponseFrame.BodyEnd(Chunk.array(e), Some(eCtx)))

    val bigEndLast: RequestID => List[ResponseFrame] = id =>
      val h    = """{"jsonrpc":"2.0","result":"""".getBytes("UTF-8")
      val e    = s"""${"c" * 80}","id":1}""".getBytes("UTF-8")
      val eCtx = Fixtures.idContextOf(h ++ e, id)
      List(ResponseFrame.Header(Chunk.array(h), None), ResponseFrame.BodyEnd(Chunk.array(e), Some(eCtx)))

    def runSoloCase(name: String, maxBytes: Long, framesOf: RequestID => List[ResponseFrame]): IO[Unit] =
      Supervisor[IO](await = false).use { sup =>
        for
          stored  <- Ref.of[IO, Int](0)
          removed <- Ref.of[IO, Int](0)
          entry   <- InFlightEntry.create(RequestID.Num(1), maxBytes = maxBytes, shouldStore = true)
          upstream = Stream.emits(framesOf(RequestID.Num(1)))
          _ <- entry.subscribeResource(removed.update(_ + 1)).use { acq =>
            assert(acq, s"$name (solo): initiator should acquire")
            for
              _ <- InFlightEntry.runProducer(
                entry,
                upstream,
                sup,
                (_, _, _) => stored.update(_ + 1),
                removed.update(_ + 1)
              )
              r1 <- entry.subscribe(RequestID.Num(1), isInitiator = true, IO.unit, Stream.empty).compile.toList
              s  <- stored.get
              rm <- removed.get
            yield
              assertEquals(s, 0, s"$name (solo): must not store oversized response")
              assert(rm >= 1, s"$name (solo): must remove oversized entry")
              val s1 = decodeUtf8(r1)
              assert(io.circe.parser.parse(s1).isRight, s"$name (solo): initiator JSON invalid: $s1")
              assert(s1.contains(""""id":1"""), s"$name (solo): initiator missing id:1: $s1")
          }
        yield ()
      }

    for
      _ <- runCase("Header oversized ID-first", maxBytes = 64L, bigHeaderFirst)
      _ <- runCase("Header oversized ID-last", maxBytes = 64L, bigHeaderLast)
      _ <- runCase("Body oversized ID-first", maxBytes = 64L, bigBodyFirst)
      _ <- runCase("Body oversized ID-last", maxBytes = 64L, bigBodyLast)
      _ <- runCase("BodyEnd oversized ID-first", maxBytes = 64L, bigEndFirst)
      _ <- runCase("BodyEnd oversized ID-last", maxBytes = 64L, bigEndLast)
      _ <- runSoloCase("Header oversized ID-first", maxBytes = 64L, bigHeaderFirst)
      _ <- runSoloCase("Body oversized ID-first", maxBytes = 64L, bigBodyFirst)
      _ <- runSoloCase("BodyEnd oversized ID-last", maxBytes = 64L, bigEndLast)
    yield ()
  }

  test("multi-frame RPC error (ErrorHeader + ErrorBody + ErrorBodyEnd) reaches initiator while follower falls back") {
    Supervisor[IO](await = false).use { sup =>
      for
        stored <- Ref.of[IO, Int](0)
        entry  <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
        errCtx   = ErrorContext(ErrorSource.Node, Some(-32000), Some("bad"))
        e0       = """{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"""
        e1       = """"message":"bad""""
        e2       = """}}"""
        full     = (e0 + e1 + e2).getBytes("UTF-8")
        idCtx    = Fixtures.idContextOf(full, RequestID.Num(1))
        upstream = Stream(
          ResponseFrame.ErrorHeader(Chunk.array(e0.getBytes("UTF-8")), errCtx),
          ResponseFrame.ErrorBody(Chunk.array(e1.getBytes("UTF-8")), errCtx),
          ResponseFrame.ErrorBodyEnd(Chunk.array(e2.getBytes("UTF-8")), Some(idCtx), errCtx)
        )
        fb = Fixtures.bodyEnd("""{"jsonrpc":"2.0","id":2,"result":"fb"}""".getBytes("UTF-8"), RequestID.Num(2))
        _ <- entry.subscribeResource(IO.unit).use { _ =>
          for
            _  <- InFlightEntry.runProducer(entry, upstream, sup, (_, _, _) => stored.update(_ + 1), IO.unit)
            r1 <- entry.subscribe(RequestID.Num(1), isInitiator = true, IO.unit, Stream.empty).compile.toList
            r2 <- entry.subscribe(RequestID.Num(2), isInitiator = false, IO.unit, Stream.emit(fb)).compile.toList
            s  <- stored.get
          yield
            assertEquals(decodeUtf8(r1), e0 + e1 + e2)
            assertEquals(r1.size, 3)
            assert(r1.forall(_.isError))
            assertEquals(decodeUtf8(r2), """{"jsonrpc":"2.0","id":2,"result":"fb"}""")
            assertEquals(s, 0)
        }
      yield ()
    }
  }

  test(
    "upstream exception before TTFB and mid-stream: initiator gets exact exception, started follower gets IOException, unstarted falls back"
  ) {
    val boom = new IllegalStateException("upstream exploded")

    // Case 1: before TTFB
    val beforeTtfb = Supervisor[IO](await = false).use { sup =>
      for
        entry <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
        fb       = Fixtures.bodyEnd("""{"jsonrpc":"2.0","id":2,"result":"fb"}""".getBytes("UTF-8"), RequestID.Num(2))
        upstream = Stream.raiseError[IO](boom)
        _ <- entry.subscribeResource(IO.unit).use { _ =>
          for
            _    <- InFlightEntry.runProducer(entry, upstream, sup, (_, _, _) => IO.unit, IO.unit)
            rIni <- entry.subscribe(RequestID.Num(1), isInitiator = true, IO.unit, Stream.empty).compile.toList.attempt
            rFol <- entry.subscribe(RequestID.Num(2), isInitiator = false, IO.unit, Stream.emit(fb)).compile.toList
          yield
            assertEquals(rIni, Left(boom))
            assertEquals(decodeUtf8(rFol), """{"jsonrpc":"2.0","id":2,"result":"fb"}""")
        }
      yield ()
    }

    // Case 2: mid-stream after ID-first Header
    val midStream = Supervisor[IO](await = false).use { sup =>
      for
        startedFolGotHdr <- Deferred[IO, Unit]
        entry            <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
        prefix   = """{"jsonrpc":"2.0","id":1,"result":"""".getBytes("UTF-8")
        hCtx     = Fixtures.idContextOf(prefix, RequestID.Num(1))
        upstream = Stream.emit(ResponseFrame.Header(Chunk.array(prefix), Some(hCtx))) ++
          Stream.exec(startedFolGotHdr.get) ++
          Stream.raiseError[IO](boom)
        fb = Fixtures.bodyEnd("""{"jsonrpc":"2.0","id":3,"result":"fb"}""".getBytes("UTF-8"), RequestID.Num(3))
        _ <- (entry.subscribeResource(IO.unit), entry.subscribeResource(IO.unit)).tupled.use { _ =>
          for
            _    <- InFlightEntry.runProducer(entry, upstream, sup, (_, _, _) => IO.unit, IO.unit)
            fIni <- entry
              .subscribe(RequestID.Num(1), isInitiator = true, IO.unit, Stream.empty)
              .compile
              .toList
              .attempt
              .start
            fFol <- entry
              .subscribe(RequestID.Num(2), isInitiator = false, startedFolGotHdr.complete(()).void, Stream.empty)
              .compile
              .toList
              .attempt
              .start
            rIni <- fIni.joinWithNever
            rFol <- fFol.joinWithNever
            // Unstarted follower joining after failure runs fallback
            rUnstarted <- entry
              .subscribe(RequestID.Num(3), isInitiator = false, IO.unit, Stream.emit(fb))
              .compile
              .toList
          yield
            assertEquals(rIni, Left(boom))
            rFol match
              case Left(_: java.io.IOException) => ()
              case other                        => fail(s"expected IOException for started follower, got $other")
            assertEquals(decodeUtf8(rUnstarted), """{"jsonrpc":"2.0","id":3,"result":"fb"}""")
        }
      yield ()
    }

    beforeTtfb *> midStream
  }

  test("invalid IDContext bounds (from < 0, from > to, to > size, wrong id) skip store and followers fall back") {
    val bytes       = """{"jsonrpc":"2.0","id":1,"result":42}""".getBytes("UTF-8")
    val badContexts = List(
      "from < 0"  -> IDContext(RequestID.Num(1), -1, 5),
      "from > to" -> IDContext(RequestID.Num(1), 10, 5),
      "to > size" -> IDContext(RequestID.Num(1), 0, bytes.length + 1),
      "wrong id"  -> Fixtures.idContextOf(bytes, RequestID.Num(1)).copy(value = RequestID.Num(999))
    )

    badContexts.foldLeft(IO.unit) { case (acc, (label, badCtx)) =>
      acc *> Supervisor[IO](await = false).use { sup =>
        for
          stored <- Ref.of[IO, Int](0)
          entry  <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
          fb       = Fixtures.bodyEnd("""{"jsonrpc":"2.0","id":2,"result":"fb"}""".getBytes("UTF-8"), RequestID.Num(2))
          upstream = Stream.emit(ResponseFrame.BodyEnd(Chunk.array(bytes), Some(badCtx)))
          _ <- entry.subscribeResource(IO.unit).use { _ =>
            for
              _  <- InFlightEntry.runProducer(entry, upstream, sup, (_, _, _) => stored.update(_ + 1), IO.unit)
              r1 <- entry.subscribe(RequestID.Num(1), isInitiator = true, IO.unit, Stream.empty).compile.toList
              r2 <- entry.subscribe(RequestID.Num(2), isInitiator = false, IO.unit, Stream.emit(fb)).compile.toList
              s  <- stored.get
            yield
              assertEquals(s, 0, s"$label: must not store")
              assertEquals(decodeUtf8(r1), new String(bytes, "UTF-8"), label)
              assertEquals(decodeUtf8(r2), """{"jsonrpc":"2.0","id":2,"result":"fb"}""", label)
          }
        yield ()
      }
    }
  }

  test("completeFromCache wakes waiting followers with spliced ID and rejects invalid bounds") {
    val bytes = """{"jsonrpc":"2.0","id":1,"result":"cached"}""".getBytes("UTF-8")
    val ctx   = Fixtures.idContextOf(bytes, RequestID.Num(1))
    val good  =
      ResponseCache.Entry(bytes, RequestID.Num(1), (ctx.from, ctx.to), java.time.Duration.ofSeconds(60), bytes.length)
    val bad = ResponseCache.Entry(
      bytes,
      RequestID.Num(1),
      (0, bytes.length + 10),
      java.time.Duration.ofSeconds(60),
      bytes.length
    )
    val fb = Fixtures.bodyEnd("""{"jsonrpc":"2.0","id":2,"result":"fb"}""".getBytes("UTF-8"), RequestID.Num(2))

    for
      eGood <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
      f1    <- eGood.subscribe(RequestID.Num(9), isInitiator = false, IO.unit, Stream.emit(fb)).compile.toList.start
      _     <- eGood.completeFromCache(good, IO.unit)
      r1    <- f1.joinWithNever
      _ = assertEquals(decodeUtf8(r1), """{"jsonrpc":"2.0","id":9,"result":"cached"}""")
      eBad <- InFlightEntry.create(RequestID.Num(1), maxBytes = 1024L, shouldStore = true)
      _    <- eBad.completeFromCache(bad, IO.unit)
      r2   <- eBad.subscribe(RequestID.Num(2), isInitiator = false, IO.unit, Stream.emit(fb)).compile.toList
      _ = assertEquals(decodeUtf8(r2), """{"jsonrpc":"2.0","id":2,"result":"fb"}""")
    yield ()
  }
