// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource.ExitCase
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Stream
import java.io.IOException
import java.lang.ref.WeakReference
import scala.concurrent.duration.*
import scala.util.Random

class ReplayTopicTest extends BroadcastContractSuite:

  protected def createBroadcast: IO[Broadcast[Int]] = ReplayTopic.create[Int]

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

  test("concurrent publish and subscribeResource deliver ordered duplicate-free items without gaps") {
    val totalCount = 200
    val numSubs    = 8
    for
      topic <- ReplayTopic.create[Int]
      gate  <- Deferred[IO, Unit]
      pub   <- (
        gate.get *>
          (0 until totalCount).foldLeft(IO.unit) { (acc, i) =>
            acc *> topic.publish(i).void *> IO.whenA(i % 5 == 0)(IO.cede)
          }
      ).guarantee(topic.complete()).start
      subFibers <- (1 to numSubs).toList.parTraverse { idx =>
        (gate.get *>
          IO.whenA(idx % 2 == 0)(IO.cede) *>
          topic.subscribeResource.use(_.get.compile.toList)).start
      }
      _    <- gate.complete(())
      subs <- subFibers.parTraverse(_.joinWithNever)
      _    <- pub.joinWithNever
    yield subs.foreach(out => assertEquals(out, (0 until totalCount).toList))
  }

  test("concurrent publish and complete never diverge between attached and late subscribers") {
    val rounds = 50
    (1 to rounds).toList.foldLeft(IO.unit) { (acc, _) =>
      acc *> (for
        topic       <- ReplayTopic.create[Int]
        attachedOut <- topic.subscribeResource.use { subOpt =>
          for
            fiber        <- subOpt.get.compile.toList.start
            pubAndClose  <- (topic.publish(1), topic.complete()).parTupled
            attachedList <- fiber.joinWithNever
          yield (pubAndClose._1, attachedList)
        }
        lateList <- topic.subscribeResource.use(_.get.compile.toList)
      yield
        val (published, attachedList) = attachedOut
        val expected                  = if published then List(1) else Nil
        assertEquals(attachedList, expected)
        assertEquals(lateList, expected))
    }
  }

  test("fail drains queued items for an unpulled attached subscriber and replays for a late subscriber") {
    val boom = new IllegalStateException("boom")
    for
      topic <- ReplayTopic.create[Int]
      // Attached subscriber does not start pulling until after items are published and fail is called
      attachedOut <- topic.subscribeResource.use { subOpt =>
        for
          _     <- topic.publish(10)
          _     <- topic.publish(20)
          _     <- topic.fail(boom)
          seen  <- Ref.of[IO, List[Int]](Nil)
          res   <- subOpt.get.evalTap(i => seen.update(_ :+ i)).compile.drain.attempt
          items <- seen.get
        yield (items, res)
      }
      // Late subscriber joining after fail replays snapshot then observes boom
      lateSeen  <- Ref.of[IO, List[Int]](Nil)
      lateRes   <- topic.subscribeResource.use(_.get.evalTap(i => lateSeen.update(_ :+ i)).compile.drain.attempt)
      lateItems <- lateSeen.get
    yield
      assertEquals(attachedOut, (List(10, 20), Left(boom)))
      assertEquals(lateItems, List(10, 20))
      assertEquals(lateRes, Left(boom))
  }

  test("seal releases replay buffer for late joiners without inflating subscribers count") {
    for
      topic <- ReplayTopic.create[Int]
      _     <- topic.publish(1)
      res   <- topic.subscribeResource.use { subOpt =>
        for
          fiber        <- subOpt.get.compile.toList.start
          _            <- topic.seal
          lateAndCount <- topic.subscribeResource.use { lateOpt =>
            topic.subscribers.head.compile.onlyOrError.map(n => (lateOpt, n))
          }
          _   <- topic.publish(2)
          _   <- topic.publish(3)
          _   <- topic.complete()
          out <- fiber.joinWithNever
        yield (out, lateAndCount)
      }
      afterCount <- topic.subscribers.head.compile.onlyOrError
    yield
      assertEquals(res._1, List(1, 2, 3))
      assertEquals(res._2._1, None)
      assertEquals(res._2._2, 1)
      assertEquals(afterCount, 0)
  }

  test("seal allows consumed chunks to be garbage-collected while subscriber remains attached") {
    def publishWeak(topic: ReplayTopic[Array[Byte]]): IO[WeakReference[Array[Byte]]] =
      IO.delay(new Array[Byte](1024)).flatMap { buf =>
        val ref = new WeakReference(buf)
        topic.publish(buf).as(ref)
      }

    def awaitCleared(ref: WeakReference[Array[Byte]], attempts: Int = 50): IO[Boolean] =
      IO.delay(ref.get() == null).flatMap {
        case true                   => IO.pure(true)
        case false if attempts <= 1 => IO.pure(false)
        case false => IO.blocking(System.gc()) *> IO.sleep(50.millis) *> awaitCleared(ref, attempts - 1)
      }

    for
      topic         <- ReplayTopic.create[Array[Byte]]
      firstConsumed <- Deferred[IO, Unit]
      weakFirst     <- publishWeak(topic)
      res           <- topic.subscribeResource.use { subOpt =>
        for
          fiber <- subOpt.get
            .map(_.length)
            .evalTap(_ => firstConsumed.complete(()).void)
            .compile
            .toList
            .start
          _       <- firstConsumed.get.timeout(2.seconds)
          _       <- topic.seal
          cleared <- awaitCleared(weakFirst)
          _       <- topic.publish(new Array[Byte](2048))
          _       <- topic.complete()
          lengths <- fiber.joinWithNever
        yield (cleared, lengths)
      }
    yield
      assert(res._1, "expected consumed chunk to be garbage-collected while subscriber is still attached")
      assertEquals(res._2, List(1024, 2048))
  }

  test("abort raises IOException to active subscribers and returns None to late subscribers without inflating count") {
    for
      topic <- ReplayTopic.create[Int]
      res   <- topic.subscribeResource.use { subOpt =>
        for
          fiber <- subOpt.get.compile.toList.attempt.start
          _     <- topic.abort()
          r     <- fiber.joinWithNever
        yield r
      }
      lateAndCount <- topic.subscribeResource.use { lateOpt =>
        topic.subscribers.head.compile.onlyOrError.map(n => (lateOpt, n))
      }
    yield
      assert(res.left.exists(_.isInstanceOf[IOException]), s"got $res")
      assertEquals(lateAndCount._1, None)
      assertEquals(lateAndCount._2, 0)
  }

  test("onClose runs at most once and subscribers still terminate when onClose fails") {
    val closeErr = new RuntimeException("onClose failure")
    for
      calls <- Ref.of[IO, Int](0)
      topic <- ReplayTopic.create[Int]
      out   <- topic.subscribeResource.use { subOpt =>
        for
          fiber  <- subOpt.get.compile.toList.start
          _      <- topic.publish(1)
          res1   <- topic.complete(calls.update(_ + 1) *> IO.raiseError(closeErr)).attempt
          _      <- topic.abort(calls.update(_ + 1))
          _      <- topic.fail(new IllegalStateException("ignored"), calls.update(_ + 1))
          items  <- fiber.joinWithNever.timeout(2.seconds)
          nCalls <- calls.get
        yield (res1, items, nCalls)
      }
    yield
      assertEquals(out._1, Left(closeErr))
      assertEquals(out._2, List(1))
      assertEquals(out._3, 1)
  }

  test("publish returns false after terminal transition") {
    for
      t1 <- ReplayTopic.create[Int]
      _  <- t1.complete()
      p1 <- t1.publish(1)
      t2 <- ReplayTopic.create[Int]
      _  <- t2.fail(new RuntimeException("boom"))
      p2 <- t2.publish(2)
      t3 <- ReplayTopic.create[Int]
      _  <- t3.abort()
      p3 <- t3.publish(3)
    yield
      assertEquals(p1, false)
      assertEquals(p2, false)
      assertEquals(p3, false)
  }

  test("concurrent stress: multi-subscriber joins, cancels, seal, and racing closes preserve invariants") {
    val itemCount = 25
    val expected  = (0 until itemCount).toList

    def runRound(seed: Long): IO[Unit] =
      val rng = new Random(seed)
      for
        topic  <- ReplayTopic.create[Int]
        closes <- Ref.of[IO, Int](0)
        onClose  = closes.update(_ + 1)
        producer = (0 until itemCount).toList.traverse_ { i =>
          topic.publish(i) *> (if i == itemCount / 2 then topic.seal else IO.unit) *> IO.cede
        } *> (topic.complete(onClose), topic.abort(onClose)).parTupled.void
        subs = (0 until 12).toList.map { idx =>
          val cancelEarly = idx % 3 == 0
          val takeN       = 1 + rng.nextInt(itemCount)
          IO.cede.replicateA_(idx % 4) *>
            topic.subscribeResource.use {
              case None         => IO.unit
              case Some(stream) =>
                if cancelEarly then
                  stream.take(takeN.toLong).compile.toList.attempt.flatMap {
                    case Right(items) => IO(assertEquals(items, (0 until items.size).toList))
                    case Left(_)      => IO.unit
                  }
                else
                  stream.compile.toList.attempt.flatMap {
                    case Right(items) => IO(assertEquals(items, expected))
                    case Left(_)      => IO.unit
                  }
            }
        }
        _         <- (producer :: subs).parSequence_.timeout(5.seconds)
        endSubs   <- topic.subscribers.head.compile.onlyOrError
        closeRuns <- closes.get
      yield
        assertEquals(endSubs, 0)
        assertEquals(closeRuns, 1)

    (0 until 15).toList.traverse_(i => runRound(100L + i.toLong))
  }

  test("last subscriber leaving an open topic seals head atomically before pending producer abort") {
    Supervisor[IO](await = false).use { sup =>
      for
        started     <- Deferred[IO, Unit]
        interrupted <- Deferred[IO, Unit]
        allowAbort  <- Deferred[IO, Unit]
        aborted     <- Deferred[IO, Unit]
        topic       <- ReplayTopic.create[Int]
        upstream = Stream.exec(started.complete(()).void *> IO.never)
        _ <- topic.subscribeResource.use { _ =>
          sup.supervise(
            upstream
              .interruptWhen(topic.subscribers.map(_ == 0))
              .compile
              .drain
              .guarantee(interrupted.complete(()) *> allowAbort.get *> topic.abort() *> aborted.complete(()).void)
          ) *> started.get
        }
        // Producer has observed subscribers == 0 and is interrupted, but writer.abort has NOT run yet.
        _           <- interrupted.get.timeout(2.seconds)
        followerOpt <- topic.subscribeResource.use(IO.pure)
        _           <- allowAbort.complete(())
        _           <- aborted.get.timeout(2.seconds)
        endSubs     <- topic.subscribers.head.compile.onlyOrError
      yield
        assertEquals(followerOpt, None)
        assertEquals(endSubs, 0)
    }
  }
