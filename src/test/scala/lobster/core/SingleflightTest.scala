// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.core

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import fs2.Stream
import munit.CatsEffectSuite
import scala.concurrent.duration.*

class SingleflightTest extends CatsEffectSuite:

  private def makeSingleflight(
      readBacking: String => IO[Option[String]]
  ): Resource[IO, Singleflight[String, Int, String, String]] =
    Singleflight.resource[String, Int, String, String](readBacking, ReplayTopic.create[String])

  test("complete persists to backing cache before evicting from inFlight (zero gap)") {
    for
      store <- Ref.of[IO, Map[String, String]](Map.empty)
      _     <- makeSingleflight(k => store.get.map(_.get(k))).use { sf =>
        sf.reserve("k1", 1).use {
          case Singleflight.Result.Fill(s1, writer) =>
            for
              gate <- Deferred[IO, Unit]
              done <- Deferred[IO, Unit]
              _    <- sf.launch(List(writer))(
                writer.publish("chunk-1") *>
                  gate.complete(()) *>
                  done.get *>
                  writer.publish("chunk-2") *>
                  store.update(_ + ("k1" -> "chunk-1+chunk-2")) *>
                  writer.complete
              )
              _ <- gate.get
              // Concurrent caller joins the in-flight stream
              joined <- sf.reserve("k1", 2).use {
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
              after <- sf.reserve("k1", 3).use(IO.pure)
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
            leaderFib <- sf.reserve("k-race", 1).use(IO.pure).start
            _         <- inRead.get
            // Follower arrives while leader is inside readBacking
            followerFib <- sf.reserve("k-race", 2).use(IO.pure).start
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
          leaderFib   <- sf.reserve("k-cancel", 1).use(IO.pure).start
          _           <- inRead.get
          followerFib <- sf.reserve("k-cancel", 2).use(IO.pure).start
          _           <- IO.sleep(20.millis)
          _           <- leaderFib.cancel
          followerRes <- followerFib.joinWithNever.timeout(2.seconds)
          nextRes     <- sf.reserve("k-cancel", 3).use {
            case Singleflight.Result.Fill(_, _) => IO.pure(true)
            case _                              => IO.pure(false)
          }
        yield
          assertEquals(followerRes, Singleflight.Result.Bypass())
          assert(nextRes)
      }
    yield ()
  }

  test("unstarted reservation unwinds cleanly on cancel so next caller gets a fresh Fill") {
    makeSingleflight(_ => IO.pure(None)).use { sf =>
      for
        entered <- Deferred[IO, Unit]
        fiber   <- sf
          .reserve("k", 1)
          .use(_ => entered.complete(()) *> IO.never)
          .start
        _ <- entered.get
        _ <- fiber.cancel
        // Next caller must observe a fresh Fill (reservation was aborted and evicted)
        next <- sf.reserve("k", 2).use {
          case Singleflight.Result.Fill(_, _) => IO.pure(true)
          case _                              => IO.pure(false)
        }
      yield assert(next)
    }
  }

  test("evictAndStopReplay lets attached follower finish while late caller starts a fresh flight") {
    makeSingleflight(_ => IO.pure(None)).use { sf =>
      sf.reserve("big", 1).use {
        case Singleflight.Result.Fill(s1, writer) =>
          for
            p1Sent <- Deferred[IO, Unit]
            go     <- Deferred[IO, Unit]
            _      <- sf.launch(List(writer))(
              writer.publish("p1") *>
                p1Sent.complete(()) *>
                go.get *>
                writer.publish("p2") *>
                writer.complete
            )
            _   <- p1Sent.get
            res <- sf.reserve("big", 2).use {
              case Singleflight.Result.Joined(_, s2) =>
                for
                  f1   <- s1.compile.toList.start
                  f2   <- s2.compile.toList.start
                  _    <- writer.evictAndStopReplay
                  late <- sf.reserve("big", 3).use {
                    case Singleflight.Result.Fill(_, _) => IO.pure("new-flight")
                    case Singleflight.Result.Bypass()   => IO.pure("bypass")
                    case other                          => IO.pure(other.toString)
                  }
                  _  <- go.complete(())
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
  }

  test("launch guarantees abort and inFlight eviction even when supervised program exits without closing") {
    makeSingleflight(_ => IO.pure(None)).use { sf =>
      for
        _ <- sf.reserve("k-leak", 1).use {
          case Singleflight.Result.Fill(s, writer) =>
            sf.launch(List(writer))(IO.unit) *> s.compile.drain.attempt.void
          case other => fail(s"expected Fill, got $other")
        }
        next <- sf.reserve("k-leak", 2).use {
          case Singleflight.Result.Fill(_, _) => IO.pure(true)
          case _                              => IO.pure(false)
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
        def subscribers: Stream[IO, Int]                                = Stream.emit(1)
        def publish(a: String): IO[Boolean]                             = published.update(_ :+ a).as(true)
        def complete(onClose: IO[Unit]): IO[Unit]                       = onClose *> closed.complete(()).void
        def fail(err: Throwable, onClose: IO[Unit]): IO[Unit]           = onClose *> closed.complete(()).void
        def abort(onClose: IO[Unit]): IO[Unit]                          = onClose *> closed.complete(()).void
        def subscribeResource: Resource[IO, Option[Stream[IO, String]]] =
          Resource.pure(Some(Stream.evalSeq(closed.get *> published.get)))

    Singleflight.resource[String, Int, String, String](_ => IO.pure(None), stubChannel).use { sf =>
      sf.reserve("custom", 1).use {
        case Singleflight.Result.Fill(stream, writer) =>
          for
            _      <- sf.launch(List(writer))(writer.publish("hello") *> writer.complete)
            result <- stream.compile.toList
          yield assertEquals(result, List("hello"))
        case other => fail(s"expected Fill, got $other")
      }
    }
  }

  test("launch aborts all remaining writers even if one writer's abort raises an error") {
    Singleflight.resource[String, Int, String, String](_ => IO.pure(None), ReplayTopic.create[String]).use { sf =>
      for
        secondAborted <- Deferred[IO, Unit]
        throwingWriter = new Singleflight.FlightWriter[String]:
          def publish(a: String): IO[Unit]   = IO.unit
          def evict: IO[Unit]                = IO.unit
          def evictAndStopReplay: IO[Unit]   = IO.unit
          def complete: IO[Unit]             = IO.unit
          def fail(err: Throwable): IO[Unit] = IO.unit
          def abort: IO[Unit]                = IO.raiseError(new RuntimeException("abort failed"))
          def subscribers: Stream[IO, Int]   = Stream.empty
        healthyWriter = new Singleflight.FlightWriter[String]:
          def publish(a: String): IO[Unit]   = IO.unit
          def evict: IO[Unit]                = IO.unit
          def evictAndStopReplay: IO[Unit]   = IO.unit
          def complete: IO[Unit]             = IO.unit
          def fail(err: Throwable): IO[Unit] = IO.unit
          def abort: IO[Unit]                = secondAborted.complete(()).void
          def subscribers: Stream[IO, Int]   = Stream.empty
        _ <- sf.launch(List(throwingWriter, healthyWriter))(IO.unit)
        _ <- secondAborted.get.timeout(2.seconds)
      yield ()
    }
  }
