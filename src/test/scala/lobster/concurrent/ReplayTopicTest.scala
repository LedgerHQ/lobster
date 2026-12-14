// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.concurrent

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Resource.ExitCase
import cats.effect.std.Supervisor
import fs2.Stream
import java.io.IOException
import munit.CatsEffectSuite
import scala.concurrent.duration.*

class ReplayTopicTest extends CatsEffectSuite:

  test("late subscriber replays prefix and tails live items with zero gaps or duplicates") {
    for
      topic <- ReplayTopic.create[Int]
      _     <- topic.publish(0)
      _     <- topic.publish(1)
      res   <- topic.subscribeResource.use { subOpt =>
        val sub = subOpt.getOrElse(fail("expected active subscription"))
        for
          fiber <- sub.compile.toList.start
          _     <- topic.publish(2)
          _     <- topic.publish(3)
          _     <- topic.complete()
          out   <- fiber.joinWithNever
        yield out
      }
    yield assertEquals(res, List(0, 1, 2, 3))
  }

  test("subscriber joining after complete replays all published items") {
    for
      topic <- ReplayTopic.create[String]
      _     <- topic.publish("a")
      _     <- topic.publish("b")
      _     <- topic.complete()
      out   <- topic.subscribeResource.use(_.get.compile.toList)
    yield assertEquals(out, List("a", "b"))
  }

  test("producer interrupted via subscribers signal cancels when last subscriber leaves") {
    Supervisor[IO](await = false).use { sup =>
      for
        started  <- Deferred[IO, Unit]
        canceled <- Deferred[IO, Unit]
        aborted  <- Deferred[IO, Unit]
        topic    <- ReplayTopic.create[Int]
        upstream = Stream.exec(started.complete(()).void *> IO.never.onCancel(canceled.complete(()).void))
        _ <- topic.subscribeResource.use { _ =>
          sup.supervise(
            upstream
              .onFinalizeCase {
                case ExitCase.Canceled => topic.abort() *> aborted.complete(()).void
                case _                 => IO.unit
              }
              .interruptWhen(topic.subscribers.map(_ == 0))
              .compile
              .drain
          ) *> started.get
        }
        _       <- canceled.get.timeout(2.seconds)
        _       <- aborted.get.timeout(2.seconds)
        lateSub <- topic.subscribeResource.use(IO.pure)
      yield assertEquals(lateSub, None)
    }
  }

  test("disconnecting first subscriber keeps producer alive while another subscriber is attached") {
    Supervisor[IO](await = false).use { sup =>
      for
        started  <- Deferred[IO, Unit]
        release  <- Deferred[IO, Unit]
        canceled <- Deferred[IO, Unit]
        topic    <- ReplayTopic.create[String]
        upstream = Stream.exec(started.complete(()).void *> release.get.onCancel(canceled.complete(()).void)) ++
          Stream.emit("ok")
        out <- topic.subscribeResource.use { folOpt =>
          for
            _ <- topic.subscribeResource.use { _ =>
              sup.supervise(
                upstream
                  .evalTap(topic.publish)
                  .onFinalizeCase {
                    case ExitCase.Succeeded    => topic.complete()
                    case ExitCase.Errored(err) => topic.fail(err)
                    case ExitCase.Canceled     => topic.abort()
                  }
                  .interruptWhen(topic.subscribers.map(_ == 0))
                  .compile
                  .drain
              ) *> started.get
            }
            _   <- release.complete(())
            res <- folOpt.get.compile.toList.timeout(2.seconds)
            c   <- canceled.tryGet
          yield (res, c)
        }
      yield
        assertEquals(out._1, List("ok"))
        assertEquals(out._2, None)
    }
  }

  test("unpulled subscriber Resource release decrements subscribers count cleanly") {
    for
      topic <- ReplayTopic.create[Int]
      _     <- topic.subscribeResource.use(_ => topic.subscribers.head.compile.onlyOrError.map(n => assertEquals(n, 1)))
      n     <- topic.subscribers.head.compile.onlyOrError
    yield assertEquals(n, 0)
  }

  test("concurrent publish during subscribeResource deduplicates overlap without gaps") {
    val count = 200
    for
      topic <- ReplayTopic.create[Int]
      pub   <- (0 until count)
        .foldLeft(IO.unit)((acc, i) => acc *> topic.publish(i).void)
        .guarantee(topic.complete())
        .start
      subs <- (1 to 8).toList.foldLeft(IO.pure(List.empty[List[Int]])) { (acc, _) =>
        acc.flatMap(results => topic.subscribeResource.use(_.get.compile.toList).map(_ :: results))
      }
      _ <- pub.joinWithNever
    yield subs.foreach(out => assertEquals(out, (0 until count).toList))
  }

  test("fail drains already-published items then raises exact error to both attached and late subscribers") {
    val boom = new IllegalStateException("boom")
    for
      topic <- ReplayTopic.create[Int]
      // Attached subscriber receives live items before fail, drains them, then observes boom
      attachedOut <- topic.subscribeResource.use { subOpt =>
        for
          seen  <- cats.effect.Ref.of[IO, List[Int]](Nil)
          fiber <- subOpt.get.evalTap(i => seen.update(_ :+ i)).compile.drain.attempt.start
          _     <- topic.publish(10)
          _     <- topic.publish(20)
          _     <- topic.fail(boom)
          res   <- fiber.joinWithNever
          items <- seen.get
        yield (items, res)
      }
      // Late subscriber joining after fail replays snapshot then observes boom
      lateSeen  <- cats.effect.Ref.of[IO, List[Int]](Nil)
      lateRes   <- topic.subscribeResource.use(_.get.evalTap(i => lateSeen.update(_ :+ i)).compile.drain.attempt)
      lateItems <- lateSeen.get
    yield
      assertEquals(attachedOut, (List(10, 20), Left(boom)))
      assertEquals(lateItems, List(10, 20))
      assertEquals(lateRes, Left(boom))
  }

  test("stopReplay releases replay buffer for late joiners while keeping attached subscribers live") {
    for
      topic <- ReplayTopic.create[Int]
      _     <- topic.publish(1)
      res   <- topic.subscribeResource.use { subOpt =>
        for
          fiber <- subOpt.get.compile.toList.start
          _     <- topic.stopReplay
          late  <- topic.subscribeResource.use(IO.pure)
          _     <- topic.publish(2)
          _     <- topic.publish(3)
          _     <- topic.complete()
          out   <- fiber.joinWithNever
        yield (out, late)
      }
    yield
      assertEquals(res._1, List(1, 2, 3))
      assertEquals(res._2, None)
  }

  test("abort raises IOException to active subscribers and returns None to late subscribers") {
    for
      topic <- ReplayTopic.create[Int]
      res   <- topic.subscribeResource.use { subOpt =>
        for
          fiber <- subOpt.get.compile.toList.attempt.start
          _     <- topic.abort()
          r     <- fiber.joinWithNever
        yield r
      }
      late <- topic.subscribeResource.use(IO.pure)
    yield
      assert(res.left.exists(_.isInstanceOf[IOException]), s"got $res")
      assertEquals(late, None)
  }
