// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Stream
import munit.CatsEffectSuite
import scala.concurrent.duration.*

class SingleflightTest extends CatsEffectSuite:

  private def makeSingleflight(
      readBacking: String => IO[Option[String]]
  ): Resource[IO, Singleflight[String, Int, String, String]] =
    Singleflight.resource[String, Int, String, String](readBacking, ReplayTopic.create[String])

  private def runSingle(
      sf: Singleflight[String, Int, String, String],
      key: String,
      meta: Int
  )(produce: Singleflight.FlightWriter[String] => IO[Unit]): Resource[IO, Singleflight.Result[Int, String, String]] =
    sf.run(List((key, meta)))(_._1, _._2)(_.headOption.traverse_((_, w) => produce(w))).map(_.head._2)

  test("complete persists to backing cache before evicting from inFlight (zero gap)") {
    for
      store <- Ref.of[IO, Map[String, String]](Map.empty)
      gate  <- Deferred[IO, Unit]
      done  <- Deferred[IO, Unit]
      _     <- makeSingleflight(k => store.get.map(_.get(k))).use { sf =>
        runSingle(sf, "k1", 1) { writer =>
          writer.publish("chunk-1") *>
            gate.complete(()) *>
            done.get *>
            writer.publish("chunk-2") *>
            store.update(_ + ("k1" -> "chunk-1+chunk-2")) *>
            writer.complete
        }.use {
          case Singleflight.Result.Fill(s1) =>
            for
              _ <- gate.get
              // Concurrent caller joins the in-flight stream
              joined <- runSingle(sf, "k1", 2)(_ => IO.unit).use {
                case Singleflight.Result.Joined(meta, s2) =>
                  for
                    f1 <- s1.compile.toList.start
                    f2 <- s2.compile.toList.start
                    _  <- done.complete(())
                    r1 <- f1.joinWithNever
                    r2 <- f2.joinWithNever
                  yield (meta, r1, r2)
                case other => fail(s"expected Joined, got $other")
              }
              // Immediately after complete, next caller sees Hit directly from backing cache
              after <- runSingle(sf, "k1", 3)(_ => IO.unit).use(IO.pure)
            yield
              assertEquals(joined, (1, List("chunk-1", "chunk-2"), List("chunk-1", "chunk-2")))
              assertEquals(after, Singleflight.Result.Hit("chunk-1+chunk-2"))
          case other => fail(s"expected Fill, got $other")
        }
      }
    yield ()
  }

  test(
    "backing hit during readBacking delivers Hit directly to both leader and waiting follower without creating a channel"
  ) {
    for
      inRead       <- Deferred[IO, Unit]
      releaseRead  <- Deferred[IO, Option[String]]
      channelCount <- Ref.of[IO, Int](0)
      countingChan = channelCount.update(_ + 1) *> ReplayTopic.create[String]
      _ <- Singleflight
        .resource[String, Int, String, String](_ => inRead.complete(()) *> releaseRead.get, countingChan)
        .use { sf =>
          for
            leaderFib   <- runSingle(sf, "k-race", 1)(_ => IO.unit).use(IO.pure).start
            _           <- inRead.get
            followerFib <- runSingle(sf, "k-race", 2)(_ => IO.unit).use(IO.pure).start
            _           <- IO.sleep(20.millis)
            _           <- releaseRead.complete(Some("cached-value"))
            leaderRes   <- leaderFib.joinWithNever.timeout(2.seconds)
            followerRes <- followerFib.joinWithNever.timeout(2.seconds)
            created     <- channelCount.get
          yield
            assertEquals(leaderRes, Singleflight.Result.Hit("cached-value"))
            assertEquals(followerRes, Singleflight.Result.Hit("cached-value"))
            assertEquals(created, 0)
        }
    yield ()
  }

  test("leader canceled during readBacking wakes waiting follower cleanly and evicts key") {
    for
      inRead      <- Deferred[IO, Unit]
      blockLeader <- Ref.of[IO, Boolean](true)
      readBacking = (_: String) =>
        blockLeader.getAndSet(false).flatMap {
          case true  => inRead.complete(()) *> IO.never
          case false => IO.pure(None)
        }
      _ <- makeSingleflight(readBacking).use { sf =>
        for
          leaderFib   <- runSingle(sf, "k-cancel", 1)(_ => IO.unit).use(IO.pure).start
          _           <- inRead.get
          followerFib <- runSingle(sf, "k-cancel", 2)(_ => IO.unit).use(IO.pure).start
          _           <- IO.sleep(20.millis)
          _           <- leaderFib.cancel
          followerRes <- followerFib.joinWithNever.timeout(2.seconds)
          nextRes     <- runSingle(sf, "k-cancel", 3)(_.complete).use {
            case Singleflight.Result.Fill(_) => IO.pure(true)
            case _                           => IO.pure(false)
          }
        yield
          assertEquals(followerRes, Singleflight.Result.Bypass)
          assert(nextRes)
      }
    yield ()
  }

  test("batch cancellation mid-acquisition unwinds already claimed keys") {
    for
      inSecond <- Deferred[IO, Unit]
      readBacking = (k: String) =>
        if k == "k1" then IO.pure(None)
        else inSecond.complete(()) *> IO.never
      _ <- makeSingleflight(readBacking).use { sf =>
        for
          fib <- sf
            .run(List(("k1", 1), ("k2", 2)))(_._1, _._2)(_ => IO.unit)
            .use(_ => IO.unit)
            .start
          _ <- inSecond.get
          _ <- fib.cancel
          // k1 must have been aborted and evicted so a fresh caller gets Fill
          next <- runSingle(sf, "k1", 3)(_.complete).use {
            case Singleflight.Result.Fill(_) => IO.pure(true)
            case _                           => IO.pure(false)
          }
        yield assert(next)
      }
    yield ()
  }

  test("evictAndStopReplay lets attached follower finish while late caller starts a fresh flight") {
    for
      p1Sent  <- Deferred[IO, Unit]
      evicted <- Deferred[IO, Unit]
      go      <- Deferred[IO, Unit]
      _       <- makeSingleflight(_ => IO.pure(None)).use { sf =>
        runSingle(sf, "big", 1) { writer =>
          writer.publish("p1") *>
            p1Sent.complete(()) *>
            go.get *>
            writer.evictAndStopReplay *>
            evicted.complete(()) *>
            writer.publish("p2") *>
            writer.complete
        }.use {
          case Singleflight.Result.Fill(s1) =>
            for
              _   <- p1Sent.get
              res <- runSingle(sf, "big", 2)(_ => IO.unit).use {
                case Singleflight.Result.Joined(_, s2) =>
                  for
                    f1   <- s1.compile.toList.start
                    f2   <- s2.compile.toList.start
                    _    <- go.complete(())
                    _    <- evicted.get
                    late <- runSingle(sf, "big", 3)(_.complete).use {
                      case Singleflight.Result.Fill(_) => IO.pure("new-flight")
                      case Singleflight.Result.Bypass  => IO.pure("bypass")
                      case other                       => IO.pure(other.toString)
                    }
                    r1 <- f1.joinWithNever.timeout(2.seconds)
                    r2 <- f2.joinWithNever.timeout(2.seconds)
                  yield (r1, r2, late)
                case other => fail(s"expected Joined, got $other")
              }
            yield
              assertEquals(res._1, List("p1", "p2"))
              assertEquals(res._2, List("p1", "p2"))
              assertEquals(res._3, "new-flight")
          case other => fail(s"expected Fill, got $other")
        }
      }
    yield ()
  }

  test("run guarantees abort and inFlight eviction even when producer exits without closing") {
    makeSingleflight(_ => IO.pure(None)).use { sf =>
      for
        _ <- runSingle(sf, "k-leak", 1)(_ => IO.unit).use {
          case Singleflight.Result.Fill(s) => s.compile.drain.attempt.void
          case other                       => fail(s"expected Fill, got $other")
        }
        next <- runSingle(sf, "k-leak", 2)(_.complete).use {
          case Singleflight.Result.Fill(_) => IO.pure(true)
          case _                           => IO.pure(false)
        }
      yield assert(next)
    }
  }

  test("works with any custom Broadcast implementation (decoupled from ReplayTopic)") {
    val stubChannel: IO[Broadcast[String]] =
      for
        published <- Ref.of[IO, List[String]](Nil)
        closed    <- Deferred[IO, Unit]
      yield new Broadcast[String]:
        private def closeOnce(onClose: IO[Unit]): IO[Unit]              = closed.complete(()).ifM(onClose, IO.unit)
        def subscribers: Stream[IO, Int]                                = Stream.emit(1)
        def publish(a: String): IO[Boolean]                             = published.update(_ :+ a).as(true)
        def complete(onClose: IO[Unit]): IO[Unit]                       = closeOnce(onClose)
        def fail(err: Throwable, onClose: IO[Unit]): IO[Unit]           = closeOnce(onClose)
        def abort(onClose: IO[Unit]): IO[Unit]                          = closeOnce(onClose)
        def subscribeResource: Resource[IO, Option[Stream[IO, String]]] =
          Resource.pure(Some(Stream.evalSeq(closed.get *> published.get)))

    Singleflight.resource[String, Int, String, String](_ => IO.pure(None), stubChannel).use { sf =>
      runSingle(sf, "custom", 1)(w => w.publish("hello") *> w.complete).use {
        case Singleflight.Result.Fill(stream) =>
          stream.compile.toList.map(assertEquals(_, List("hello")))
        case other => fail(s"expected Fill, got $other")
      }
    }
  }

  test("run deduplicates intra-batch duplicate keys and calls produce once") {
    for
      producedKeys <- Ref.of[IO, List[String]](Nil)
      _            <- makeSingleflight(_ => IO.pure(None)).use { sf =>
        sf.run(List(("dup", 1), ("dup", 2)))(_._1, _._2) { claimed =>
          producedKeys.set(claimed.map(_._1._1)) *>
            claimed.traverse_ { case (_, w) => w.publish("val") *> w.complete }
        }.use { results =>
          val s1 = results(0)._2 match
            case Singleflight.Result.Fill(s) => s.compile.toList
            case other                       => fail(s"expected Fill, got $other")
          val s2 = results(1)._2 match
            case Singleflight.Result.Joined(1, s) => s.compile.toList
            case other                            => fail(s"expected Joined(1, _), got $other")
          for
            (r1, r2) <- (s1, s2).parTupled
            keys     <- producedKeys.get
          yield
            assertEquals(keys, List("dup"))
            assertEquals(r1, List("val"))
            assertEquals(r2, List("val"))
        }
      }
    yield ()
  }

  test("writer.fail propagates error to leader and joined follower and evicts key") {
    val boom = new RuntimeException("upstream failed")
    for
      gate <- Deferred[IO, Unit]
      go   <- Deferred[IO, Unit]
      _    <- makeSingleflight(_ => IO.pure(None)).use { sf =>
        runSingle(sf, "k-fail", 1)(w => gate.complete(()) *> go.get *> w.fail(boom)).use {
          case Singleflight.Result.Fill(s1) =>
            for
              _        <- gate.get
              (e1, e2) <- runSingle(sf, "k-fail", 2)(_ => IO.unit).use {
                case Singleflight.Result.Joined(_, s2) =>
                  for
                    f1 <- s1.compile.drain.attempt.start
                    f2 <- s2.compile.drain.attempt.start
                    _  <- go.complete(())
                    r1 <- f1.joinWithNever
                    r2 <- f2.joinWithNever
                  yield (r1, r2)
                case other => fail(s"expected Joined, got $other")
              }
              nextIsFill <- runSingle(sf, "k-fail", 3)(_.complete).use {
                case Singleflight.Result.Fill(_) => IO.pure(true)
                case _                           => IO.pure(false)
              }
            yield
              assertEquals(e1, Left(boom))
              assertEquals(e2, Left(boom))
              assert(nextIsFill)
          case other => fail(s"expected Fill, got $other")
        }
      }
    yield ()
  }

  test("unhandled error in produce aborts flight and evicts key") {
    makeSingleflight(_ => IO.pure(None)).use { sf =>
      for
        res <- runSingle(sf, "k-err", 1)(_ => IO.raiseError(new RuntimeException("boom"))).use {
          case Singleflight.Result.Fill(s) => s.compile.drain.attempt
          case other                       => fail(s"expected Fill, got $other")
        }
        nextIsFill <- runSingle(sf, "k-err", 2)(_.complete).use {
          case Singleflight.Result.Fill(_) => IO.pure(true)
          case _                           => IO.pure(false)
        }
      yield
        assert(res.isLeft)
        assert(nextIsFill)
    }
  }

  test("error in readBacking evicts key and wakes waiting follower cleanly") {
    val boom = new RuntimeException("cache down")
    for
      inRead     <- Deferred[IO, Unit]
      failLeader <- Ref.of[IO, Boolean](true)
      readBacking = (_: String) =>
        failLeader.getAndSet(false).flatMap {
          case true  => inRead.complete(()) *> IO.sleep(20.millis) *> IO.raiseError(boom)
          case false => IO.pure(None)
        }
      _ <- makeSingleflight(readBacking).use { sf =>
        for
          leaderFib   <- runSingle(sf, "k-read-err", 1)(_ => IO.unit).use(IO.pure).attempt.start
          _           <- inRead.get
          followerFib <- runSingle(sf, "k-read-err", 2)(_ => IO.unit).use(IO.pure).start
          leaderRes   <- leaderFib.joinWithNever.timeout(2.seconds)
          followerRes <- followerFib.joinWithNever.timeout(2.seconds)
          nextIsFill  <- runSingle(sf, "k-read-err", 3)(_.complete).use {
            case Singleflight.Result.Fill(_) => IO.pure(true)
            case _                           => IO.pure(false)
          }
        yield
          assertEquals(leaderRes, Left(boom))
          assertEquals(followerRes, Singleflight.Result.Bypass)
          assert(nextIsFill)
      }
    yield ()
  }

  test("mixed batch resolves Hit, Fill, and Joined together") {
    for
      store <- Ref.of[IO, Map[String, String]](Map("k-hit" -> "cached"))
      gate  <- Deferred[IO, Unit]
      done  <- Deferred[IO, Unit]
      _     <- makeSingleflight(k => store.get.map(_.get(k))).use { sf =>
        runSingle(sf, "k-join", 10)(w => w.publish("joined-val") *> gate.complete(()) *> done.get *> w.complete).use {
          case Singleflight.Result.Fill(_) =>
            for
              _ <- gate.get
              _ <- sf
                .run(List(("k-hit", 1), ("k-join", 2), ("k-fill", 3)))(_._1, _._2) { claimed =>
                  claimed.traverse_ { case (_, w) => w.publish("filled-val") *> w.complete }
                }
                .use { results =>
                  val hitOk = results(0)._2 == Singleflight.Result.Hit("cached")
                  val joinF = results(1)._2 match
                    case Singleflight.Result.Joined(10, s) => s.compile.toList
                    case other                             => fail(s"expected Joined(10, _), got $other")
                  val fillF = results(2)._2 match
                    case Singleflight.Result.Fill(s) => s.compile.toList
                    case other                       => fail(s"expected Fill, got $other")
                  for
                    _        <- done.complete(())
                    (jr, fr) <- (joinF, fillF).parTupled
                  yield
                    assert(hitOk)
                    assertEquals(jr, List("joined-val"))
                    assertEquals(fr, List("filled-val"))
                }
            yield ()
          case other => fail(s"expected Fill, got $other")
        }
      }
    yield ()
  }
