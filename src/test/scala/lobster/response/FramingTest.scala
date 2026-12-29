// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Resource
import cats.effect.std.Semaphore
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import lobster.Fixtures
import lobster.IDContext
import lobster.RequestID
import lobster.ResponseFrame
import lobster.Shape

class FramingTest extends munit.CatsEffectSuite:
  import ResponseStream.RequestOutcome
  import ResponseStream.respond
  import ResponseStream.thenRespond
  private val id     = RequestID.Num(1)
  private val bytes  = """{"jsonrpc":"2.0","id":1,"result":42}""".getBytes("UTF-8")
  private val end    = Fixtures.bodyEnd(bytes, id)
  private val head   = ResponseFrame.Header(Chunk.empty, IDContext.Pending)
  private val prefix = ResponseFrame.Header(Chunk.array("{broken".getBytes("UTF-8")), IDContext.Absent)

  test("chunk boundaries cannot change collected bytes, metadata or metrics after an interrupted object") {
    val metadata = Some(Chunk.singleton(1.toByte))
    val frames   = List(prefix, head, end.copy(metadata = metadata))
    (0 to frames.size).toList.traverse_ { at =>
      val s = TestStream(Stream.emits(frames.take(at)) ++ Stream.emits(frames.drop(at)))
      for
        seen      <- IO.ref(List.empty[ResponseStream.Completion])
        hits      <- s.observeCompleted(c => seen.update(c :: _)).collectSuccessful(bytes.length.toLong)
        completed <- seen.get
        small     <- s.collectSuccessful(bytes.length.toLong - 1)
      yield
        assertEquals(completed, List(ResponseStream.Completion.Success(end.id, bytes.length.toLong)))
        assertEquals(hits(id).bytes.toList, bytes.toList)
        assertEquals(hits(id).metadata, metadata)
        assertEquals(small.size, 0)
    }
  }

  test("orphan bodies and conflicting IDs invalidate the entire object, including its tail") {
    val orphan     = ResponseFrame.Body(Chunk.empty, IDContext.Pending)
    val wrong      = ResponseFrame.Body(Chunk.empty, IDContext(RequestID.Num(2), 0, 0))
    val identified = ResponseFrame.Header(Chunk.empty, end.id)
    List(List(orphan, end), List(head, wrong, end), List(identified, wrong, end)).traverse_ { frames =>
      TestStream(Stream.emits(frames)).collectSuccessful(1024L).map(hits => assert(hits.isEmpty))
    }
  }

  test("the wire rejects a truncated object and a second header after output has started") {
    List(List(prefix), List(prefix, head, end)).traverse_ { frames =>
      val wire = TestStream(Stream.emits(frames).flatMap(f => Stream.emit(f))).encode(Shape.Multiple)
      wire.compile.drain.attempt.map(r => assert(r.isLeft))
    }
  }

  test("a standalone terminal response cannot complete the previous stream's unfinished object") {
    val cut   = TestStream(Stream.emit(prefix))
    val whole = TestStream(Stream.emit(end))
    List(cut ++ whole, ResponseStream.concat(List(cut, whole))).traverse_ { s =>
      for
        writes <- IO.ref(0)
        result <- s.tapSuccessful(1024)(_ => writes.update(_ + 1)).drain.attempt
        count  <- writes.get
      yield
        assertEquals(count, 0)
        assert(result.isLeft)
    }
  }

  test("composed effects and leases run lazily, in order, once per consumption") {
    for
      log <- IO.ref(List.empty[String])
      record = (s: String) => log.update(_ :+ s)
      lease  = Resource.make(record("acquire"))(_ => record("release"))
      s = record("before").thenRespond(lease.respond(_ => record("use").respond(_ => TestStream(Stream.emit(end)))))
      before <- log.get
      _      <- (s ++ s).drain
      after  <- log.get
    yield
      assertEquals(before, Nil)
      assertEquals(after, List.fill(2)(List("before", "acquire", "use", "release")).flatten)
  }

  test("request observers report one failure for a truncated or interrupted response at any chunk boundary") {
    List(List(prefix), List(prefix, head, end)).traverse_ { frames =>
      (0 to frames.size).toList.traverse_ { at =>
        val s = TestStream(Stream.emits(frames.take(at)) ++ Stream.emits(frames.drop(at)))
        for
          outcomes <- IO.ref(List.empty[RequestOutcome])
          seen     <- s.observeRequest(_ => false)(o => outcomes.update(o :: _)).collectSuccessful(1024)
          result   <- outcomes.get
        yield
          assertEquals(result, List(RequestOutcome.Failed))
          assertEquals(seen.get(id).map(_.bytes.toList), Option.when(frames.contains(end))(bytes.toList))
      }
    }
  }

  test("cancelling a stream after its header releases exactly one merge permit") {
    Supervisor[IO].use { supervisor =>
      for
        sem     <- Semaphore[IO](1)
        started <- Deferred[IO, Unit]
        input = Stream.emit(head) ++ Stream.exec(started.complete(()).void *> IO.never)
        fiber  <- supervisor.supervise(input.through(ResponseStream.synchronize(sem)).compile.drain)
        _      <- started.get
        during <- sem.available
        _      <- fiber.cancel
        after  <- sem.available
      yield
        assertEquals(during, 0L)
        assertEquals(after, 1L)
    }
  }
