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
import scala.util.Random

class SingleflightTest extends CatsEffectSuite:

  private def makeSingleflight: Resource[IO, Singleflight[String, Int, String]] =
    Singleflight.resource[String, Int, String](ReplayTopic.create[String])

  private def runSingle(
      sf: Singleflight[String, Int, String],
      key: String,
      meta: Int
  )(
      produce: Singleflight.FlightWriter[String] => IO[Unit]
  ): Resource[IO, Singleflight.Result[Int, Stream[IO, String]]] =
    sf.run(List(Singleflight.Request(key, meta)))(jobs => produce(jobs.head.writer)).map(_.head)

  test("concurrent follower joins in-flight broadcast and receives all items with leader meta") {
    for
      gate <- Deferred[IO, Unit]
      done <- Deferred[IO, Unit]
      _    <- makeSingleflight.use { sf =>
        runSingle(sf, "k1", 1) { writer =>
          writer.publish("chunk-1") *>
            gate.complete(()) *>
            done.get *>
            writer.publish("chunk-2") *>
            writer.complete
        }.use {
          case Singleflight.Result.Fill(s1) =>
            for
              _      <- gate.get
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
              // After complete, key is evicted so next caller starts a fresh Fill
              after <- runSingle(sf, "k1", 3)(_.complete).use {
                case Singleflight.Result.Fill(_) => IO.pure(true)
                case _                           => IO.pure(false)
              }
            yield
              assertEquals(joined, (1, List("chunk-1", "chunk-2"), List("chunk-1", "chunk-2")))
              assert(after)
          case other => fail(s"expected Fill, got $other")
        }
      }
    yield ()
  }

  test("batch cancellation mid-acquisition unwinds already claimed keys") {
    for
      inSecond <- Deferred[IO, Unit]
      count    <- Ref.of[IO, Int](0)
      slowChan = count.getAndUpdate(_ + 1).flatMap {
        case 0 => ReplayTopic.create[String]
        case _ => inSecond.complete(()) *> IO.never
      }
      _ <- Singleflight.resource[String, Int, String](slowChan).use { sf =>
        for
          fib <- sf
            .run(List(Singleflight.Request("k1", 1), Singleflight.Request("k2", 2)))(_ => IO.unit)
            .use(_ => IO.unit)
            .start
          _ <- inSecond.get
          _ <- fib.cancel
          // k1 must have been aborted and evicted so a fresh caller gets Fill
          _    <- count.set(0)
          next <- runSingle(sf, "k1", 3)(_.complete).use {
            case Singleflight.Result.Fill(_) => IO.pure(true)
            case _                           => IO.pure(false)
          }
        yield assert(next)
      }
    yield ()
  }

  test("evict seals channel and lets attached follower finish while late caller starts a fresh flight") {
    for
      p1Sent  <- Deferred[IO, Unit]
      evicted <- Deferred[IO, Unit]
      go      <- Deferred[IO, Unit]
      _       <- makeSingleflight.use { sf =>
        runSingle(sf, "big", 1) { writer =>
          writer.publish("p1") *>
            p1Sent.complete(()) *>
            go.get *>
            writer.evict *>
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
    makeSingleflight.use { sf =>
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
        def subscribers: Stream[IO, Int]    = Stream.emit(1)
        def publish(a: String): IO[Boolean] = published.update(_ :+ a).as(true)
        protected def close(reason: Broadcast.CloseReason, onClose: IO[Unit]): IO[Unit] =
          onClose *> closed.complete(()).void
        def seal: IO[Unit]                                              = IO.unit
        def subscribeResource: Resource[IO, Option[Stream[IO, String]]] =
          Resource.pure(Some(Stream.evalSeq(closed.get *> published.get)))

    Singleflight.resource[String, Int, String](stubChannel).use { sf =>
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
      _            <- makeSingleflight.use { sf =>
        sf.run(List(Singleflight.Request("dup", 1), Singleflight.Request("dup", 2))) { jobs =>
          producedKeys.set(jobs.map(_.key).toList) *>
            jobs.traverse_(j => j.writer.publish("val") *> j.writer.complete)
        }.use { results =>
          val s1 = results(0) match
            case Singleflight.Result.Fill(s) => s.compile.toList
            case other                       => fail(s"expected Fill, got $other")
          val s2 = results(1) match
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
      _    <- makeSingleflight.use { sf =>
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
    makeSingleflight.use { sf =>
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

  test("mixed batch resolves Fill and Joined together") {
    for
      gate <- Deferred[IO, Unit]
      done <- Deferred[IO, Unit]
      _    <- makeSingleflight.use { sf =>
        runSingle(sf, "k-join", 10)(w => w.publish("joined-val") *> gate.complete(()) *> done.get *> w.complete).use {
          case Singleflight.Result.Fill(_) =>
            for
              _ <- gate.get
              _ <- sf
                .run(List(Singleflight.Request("k-join", 2), Singleflight.Request("k-fill", 3))) { jobs =>
                  jobs.traverse_(j => j.writer.publish("filled-val") *> j.writer.complete)
                }
                .use { results =>
                  val joinF = results(0) match
                    case Singleflight.Result.Joined(10, s) => s.compile.toList
                    case other                             => fail(s"expected Joined(10, _), got $other")
                  val fillF = results(1) match
                    case Singleflight.Result.Fill(s) => s.compile.toList
                    case other                       => fail(s"expected Fill, got $other")
                  for
                    _        <- done.complete(())
                    (jr, fr) <- (joinF, fillF).parTupled
                  yield
                    assertEquals(jr, List("joined-val"))
                    assertEquals(fr, List("filled-val"))
                }
            yield ()
          case other => fail(s"expected Fill, got $other")
        }
      }
    yield ()
  }

  test("run(Nil) returns empty list without invoking produce") {
    for
      called <- Ref.of[IO, Boolean](false)
      res    <- makeSingleflight.use { sf =>
        sf.run(Nil)(_ => called.set(true)).use(IO.pure)
      }
      wasCalled <- called.get
    yield
      assertEquals(res, Nil)
      assert(!wasCalled)
  }

  test("launchProducer failure after supervisor shutdown rolls back acquired slots") {
    for
      aborted <- Ref.of[IO, Boolean](false)
      chan = ReplayTopic.create[String].map { inner =>
        new Broadcast[String]:
          def subscribers: Stream[IO, Int]                                                = inner.subscribers
          def publish(a: String): IO[Boolean]                                             = inner.publish(a)
          protected def close(reason: Broadcast.CloseReason, onClose: IO[Unit]): IO[Unit] =
            reason match
              case Broadcast.CloseReason.Complete  => inner.complete(onClose)
              case Broadcast.CloseReason.Fail(err) => inner.fail(err, onClose)
              case Broadcast.CloseReason.Abort     => aborted.set(true) *> inner.abort(onClose)
          def seal: IO[Unit]                                              = inner.seal
          def subscribeResource: Resource[IO, Option[Stream[IO, String]]] = inner.subscribeResource
      }
      sf  <- Singleflight.resource[String, Int, String](chan).use(IO.pure)
      res <- runSingle(sf, "k-closed", 1)(_.complete).use(IO.pure).attempt
      was <- aborted.get
    yield
      assert(res.isLeft)
      assert(was)
  }

  test("evicts key even when a custom Broadcast.abort fails before invoking onClose") {
    for
      calls     <- Ref.of[IO, Int](0)
      abortDone <- Deferred[IO, Unit]
      chan = calls.getAndUpdate(_ + 1).flatMap {
        case 0 =>
          ReplayTopic.create[String].map { inner =>
            new Broadcast[String]:
              def subscribers: Stream[IO, Int]                                                = inner.subscribers
              def publish(a: String): IO[Boolean]                                             = inner.publish(a)
              protected def close(reason: Broadcast.CloseReason, onClose: IO[Unit]): IO[Unit] =
                reason match
                  case Broadcast.CloseReason.Complete  => inner.complete(onClose)
                  case Broadcast.CloseReason.Fail(err) => inner.fail(err, onClose)
                  case Broadcast.CloseReason.Abort     => IO.raiseError(new RuntimeException("abort boom"))
              def seal: IO[Unit]                                              = inner.seal
              def subscribeResource: Resource[IO, Option[Stream[IO, String]]] = inner.subscribeResource
          }
        case _ => ReplayTopic.create[String]
      }
      nextIsFill <- Singleflight.resource[String, Int, String](chan).use { sf =>
        for
          _ <- runSingle(sf, "k-abort-err", 1)(w => w.abort.attempt *> abortDone.complete(()).void).use { _ =>
            abortDone.get.timeout(2.seconds)
          }
          ok <- runSingle(sf, "k-abort-err", 2)(_.complete).use {
            case Singleflight.Result.Fill(_) => IO.pure(true)
            case _                           => IO.pure(false)
          }
        yield ok
      }
    yield assert(nextIsFill)
  }

  test("cancellation during blocking subscribeResource cancels cleanly and evicts fresh flight") {
    for
      inSub   <- Deferred[IO, Unit]
      aborted <- Ref.of[IO, Boolean](false)
      calls   <- Ref.of[IO, Int](0)
      chan = calls.getAndUpdate(_ + 1).flatMap {
        case 0 =>
          ReplayTopic.create[String].map { inner =>
            new Broadcast[String]:
              def subscribers: Stream[IO, Int]                                                = inner.subscribers
              def publish(a: String): IO[Boolean]                                             = inner.publish(a)
              protected def close(reason: Broadcast.CloseReason, onClose: IO[Unit]): IO[Unit] =
                reason match
                  case Broadcast.CloseReason.Complete  => inner.complete(onClose)
                  case Broadcast.CloseReason.Fail(err) => inner.fail(err, onClose)
                  case Broadcast.CloseReason.Abort     => aborted.set(true) *> inner.abort(onClose)
              def seal: IO[Unit]                                              = inner.seal
              def subscribeResource: Resource[IO, Option[Stream[IO, String]]] =
                Resource.eval(inSub.complete(()) *> IO.never)
          }
        case _ => ReplayTopic.create[String]
      }
      (wasAborted, nextIsFill) <- Singleflight.resource[String, Int, String](chan).use { sf =>
        for
          fib <- runSingle(sf, "k-sub-cancel", 1)(_.complete).use(IO.pure).start
          _   <- inSub.get
          _   <- fib.cancel.timeout(2.seconds)
          ab  <- aborted.get
          ok  <- runSingle(sf, "k-sub-cancel", 2)(_.complete).use {
            case Singleflight.Result.Fill(_) => IO.pure(true)
            case _                           => IO.pure(false)
          }
        yield (ab, ok)
      }
    yield
      assert(wasAborted)
      assert(nextIsFill)
  }

  test("Broadcast enforces mutual exclusion and idempotence across complete, fail, and abort") {
    for
      reasons  <- Ref.of[IO, List[Broadcast.CloseReason]](Nil)
      onCloses <- Ref.of[IO, Int](0)
      ch = new Broadcast[String]:
        def subscribers: Stream[IO, Int]                                                = Stream.empty
        def publish(a: String): IO[Boolean]                                             = IO.pure(false)
        protected def close(reason: Broadcast.CloseReason, onClose: IO[Unit]): IO[Unit] =
          reasons.update(_ :+ reason) *> onClose
        def seal: IO[Unit]                                              = IO.unit
        def subscribeResource: Resource[IO, Option[Stream[IO, String]]] = Resource.pure(None)
      bump = onCloses.update(_ + 1)
      _ <- ch.complete(bump)
      _ <- ch.fail(new RuntimeException("late"), bump)
      _ <- ch.abort(bump)
      _ <- ch.complete(bump)
      r <- reasons.get
      n <- onCloses.get
    yield
      assertEquals(r, List(Broadcast.CloseReason.Complete))
      assertEquals(n, 1)
  }

  test("Broadcast concurrent terminal calls wait for the winning close to finish before returning") {
    for
      entered  <- Deferred[IO, Unit]
      release  <- Deferred[IO, Unit]
      finished <- Ref.of[IO, Boolean](false)
      ch = new Broadcast[String]:
        def subscribers: Stream[IO, Int]                                                = Stream.empty
        def publish(a: String): IO[Boolean]                                             = finished.get.map(!_)
        protected def close(reason: Broadcast.CloseReason, onClose: IO[Unit]): IO[Unit] =
          entered.complete(()) *> release.get *> finished.set(true) *> onClose
        def seal: IO[Unit]                                              = IO.unit
        def subscribeResource: Resource[IO, Option[Stream[IO, String]]] = Resource.pure(None)
      f1 <- ch.complete().start
      _  <- entered.get
      f2 <- ch.abort().start
      // f2 must not complete while f1's close is still blocked on `release`
      early <- f2.join.as(true).timeoutTo(50.millis, IO.pure(false))
      _     <- release.complete(())
      _     <- f1.joinWithNever.timeout(2.seconds)
      _     <- f2.joinWithNever.timeout(2.seconds)
      pub   <- ch.publish("after-close")
    yield
      assert(!early)
      assert(!pub)
  }

  test("concurrent stress: multi-fiber runs, evictions, failures, and cancels leave zero leaks or stuck keys") {
    val keys     = Vector("k0", "k1", "k2")
    val expected = List("c1", "c2", "c3")

    for
      tracked <- Ref.of[IO, List[(ReplayTopic[String], Deferred[IO, Unit])]](Nil)
      newCh =
        for
          inner  <- ReplayTopic.create[String]
          closed <- Deferred[IO, Unit]
          _      <- tracked.update((inner, closed) :: _)
        yield new Broadcast[String]:
          def subscribers: Stream[IO, Int]                                                = inner.subscribers
          def publish(a: String): IO[Boolean]                                             = inner.publish(a)
          protected def close(reason: Broadcast.CloseReason, onClose: IO[Unit]): IO[Unit] =
            val done = closed.complete(()).void
            val op   = reason match
              case Broadcast.CloseReason.Complete  => inner.complete(onClose)
              case Broadcast.CloseReason.Fail(err) => inner.fail(err, onClose)
              case Broadcast.CloseReason.Abort     => inner.abort(onClose)
            op.guarantee(done)
          def seal: IO[Unit]                                              = inner.seal
          def subscribeResource: Resource[IO, Option[Stream[IO, String]]] = inner.subscribeResource
      _ <- Singleflight.resource[String, Int, String](newCh).use { sf =>
        val workers = (0 until 40).toList.map { workerId =>
          val rng   = new Random(1000L + workerId.toLong)
          val batch =
            if workerId % 2 == 0 then List(Singleflight.Request(keys(rng.nextInt(keys.size)), workerId))
            else
              List(
                Singleflight.Request(keys(rng.nextInt(keys.size)), workerId),
                Singleflight.Request(keys(rng.nextInt(keys.size)), workerId + 100)
              )
          val outcomeKind = rng.nextInt(5)
          val cancelEarly = workerId % 5 == 0

          def runJob(job: Singleflight.Job[String, Int, String]): IO[Unit] =
            val w = job.writer
            outcomeKind match
              case 0 =>
                w.publish("c1") *> IO.cede *> w.publish("c2") *> IO.cede *> w.publish("c3") *> w.complete
              case 1 =>
                w.publish("c1") *> IO.cede *> w.evict *> w.publish("c2") *> IO.cede *> w.publish("c3") *> w.complete
              case 2 =>
                w.publish("c1") *> IO.cede *> w.fail(new RuntimeException("boom"))
              case 3 =>
                w.publish("c1") *> IO.cede *> w.abort
              case _ =>
                w.publish("c1") *> IO.cede *> IO.raiseError(new RuntimeException("unhandled"))

          IO.cede.replicateA_(workerId % 3) *>
            sf.run(batch)(_.traverse_(runJob)).use { results =>
              results.parTraverse_ {
                case Singleflight.Result.Bypass  => IO.unit
                case Singleflight.Result.Fill(s) =>
                  if cancelEarly then s.take(1).compile.drain.attempt.void
                  else
                    s.compile.toList.attempt.flatMap {
                      case Right(items) => IO(assertEquals(items, expected))
                      case Left(_)      => IO.unit
                    }
                case Singleflight.Result.Joined(_, s) =>
                  if cancelEarly then s.take(1).compile.drain.attempt.void
                  else
                    s.compile.toList.attempt.flatMap {
                      case Right(items) => IO(assertEquals(items, expected))
                      case Left(_)      => IO.unit
                    }
              }
            }
        }

        for
          _          <- workers.parSequence_.timeout(5.seconds)
          allTracked <- tracked.get
          _          <- allTracked.traverse_(_._2.get).timeout(5.seconds)
          subCounts  <- allTracked.traverse(_._1.subscribers.head.compile.onlyOrError)
          freshFills <- keys.toList.traverse { k =>
            runSingle(sf, k, 999)(_.complete).use {
              case Singleflight.Result.Fill(_) => IO.pure(true)
              case _                           => IO.pure(false)
            }
          }
        yield
          assert(subCounts.forall(_ == 0), s"leaked subscribers: $subCounts")
          assert(freshFills.forall(identity), s"stuck inFlight keys: ${keys.zip(freshFills)}")
      }
    yield ()
  }

  test("resource shutdown cancels in-flight leader fiber instead of awaiting indefinitely") {
    for
      started <- Deferred[IO, Unit]
      _       <- Singleflight
        .resource[String, Int, String](ReplayTopic.create[String])
        .use { sf =>
          runSingle(sf, "k1", 1)(_ => started.complete(()) *> IO.never).use(_ => started.get.timeout(2.seconds))
        }
        .timeout(2.seconds)
    yield ()
  }
