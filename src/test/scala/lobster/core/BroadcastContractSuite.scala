// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.std.Supervisor
import cats.syntax.all.*
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Random

/**
 * Reusable contract test suite for any [[Broadcast]] implementation.
 *
 * Mix into a `CatsEffectSuite` and implement [[createBroadcast]] to automatically verify:
 *   - mutual exclusion, idempotence, and linearizability of terminal transitions;
 *   - `publish` returning `false` after close;
 *   - `seal` rejecting late joiners while active subscribers continue receiving items;
 *   - `subscribers` returning to 0 on normal drain, error, abort, and early cancellation;
 *   - concurrent multi-subscriber stress with early cancels, `seal`, and racing closes.
 */
trait BroadcastContractSuite extends CatsEffectSuite:

  protected def createBroadcast: IO[Broadcast[Int]]

  test("contract: complete, fail, and abort are mutually exclusive and idempotent") {
    for
      ch     <- createBroadcast
      closes <- Ref.of[IO, Int](0)
      bump = closes.update(_ + 1)
      _      <- ch.complete(bump)
      _      <- ch.fail(new RuntimeException("ignored"), bump)
      _      <- ch.abort(bump)
      _      <- ch.complete(bump)
      pAfter <- ch.publish(42)
      n      <- closes.get
    yield
      assertEquals(n, 1)
      assertEquals(pAfter, false)
  }

  test("contract: publish returns false after fail and abort") {
    for
      c1 <- createBroadcast
      _  <- c1.fail(new RuntimeException("boom"))
      p1 <- c1.publish(1)
      c2 <- createBroadcast
      _  <- c2.abort()
      p2 <- c2.publish(2)
    yield
      assertEquals(p1, false)
      assertEquals(p2, false)
  }

  test("contract: seal rejects late subscribers without disrupting active subscribers") {
    for
      ch  <- createBroadcast
      out <- Supervisor[IO].use { sup =>
        ch.subscribeResource
          .use { subOpt =>
            assert(subOpt.isDefined)
            for
              fib  <- sup.supervise(subOpt.get.compile.toList)
              _    <- ch.publish(1)
              _    <- ch.seal
              late <- ch.subscribeResource.use(IO.pure)
              _    <- ch.publish(2)
              _    <- ch.complete()
              res  <- fib.joinWithNever.timeout(2.seconds)
            yield (res, late)
          }
          .guarantee(ch.complete())
      }
      subs <- ch.subscribers.head.compile.onlyOrError
    yield
      assertEquals(out._1, List(1, 2))
      assertEquals(out._2, None)
      assertEquals(subs, 0)
  }

  test("contract: subscribers count returns to 0 after early cancellation") {
    for
      ch  <- createBroadcast
      got <- Deferred[IO, Unit]
      _   <- Supervisor[IO].use { sup =>
        ch.subscribeResource
          .use { subOpt =>
            assert(subOpt.isDefined)
            for
              fib       <- sup.supervise(subOpt.get.evalTap(_ => got.complete(()).void).compile.drain)
              _         <- ch.publish(1)
              _         <- got.get.timeout(2.seconds)
              cancelFib <- sup.supervise(fib.cancel)
              _         <- cancelFib.joinWithNever.timeout(2.seconds)
            yield ()
          }
          .guarantee(ch.complete())
      }
      _    <- ch.complete()
      subs <- ch.subscribers.head.compile.onlyOrError
    yield assertEquals(subs, 0)
  }

  test("contract: concurrent multi-subscriber stress preserves invariants") {
    val itemCount = 20
    val expected  = (0 until itemCount).toList

    def round(seed: Long): IO[Unit] =
      val rng = new Random(seed)
      for
        ch     <- createBroadcast
        closes <- Ref.of[IO, Int](0)
        subCount = 10
        ready    <- Ref.of[IO, Int](0)
        allReady <- Deferred[IO, Unit]
        onClose  = closes.update(_ + 1)
        producer = allReady.get *> (0 until itemCount).toList.traverse_ { i =>
          ch.publish(i) *> (if i == itemCount / 2 then ch.seal else IO.unit) *> IO.cede
        } *> (ch.complete(onClose), ch.abort(onClose)).parTupled.void
        subs = (0 until subCount).toList.map { idx =>
          val cancelEarly = idx % 3 == 0
          val takeN       = 1 + rng.nextInt(itemCount)
          ch.subscribeResource.use {
            case None         => IO.unit
            case Some(stream) =>
              val markReady =
                ready.modify(n => (n + 1, n + 1 == subCount)).flatMap(done => allReady.complete(()).void.whenA(done))
              if cancelEarly then
                markReady *> stream.take(takeN.toLong).compile.toList.attempt.flatMap {
                  case Right(items) => IO(assertEquals(items, (0 until items.size).toList))
                  case Left(_)      => IO.unit
                }
              else
                markReady *> stream.compile.toList.attempt.flatMap {
                  case Right(items) => IO(assertEquals(items, expected))
                  case Left(_)      => IO.unit
                }
          }
        }
        _         <- (producer :: subs).parSequence_.timeout(5.seconds)
        endSubs   <- ch.subscribers.head.compile.onlyOrError
        closeRuns <- closes.get
      yield
        assertEquals(endSubs, 0)
        assertEquals(closeRuns, 1)

    (0 until 10).toList.traverse_(i => round(500L + i.toLong))
  }
