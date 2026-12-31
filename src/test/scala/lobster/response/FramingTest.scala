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
import lobster.JrpcErrors
import lobster.RequestBody
import lobster.RequestID
import lobster.ResponseBufferLimit
import lobster.ResponseFrame
import lobster.Shape
import lobster.Version

class FramingTest extends munit.CatsEffectSuite:
  import ResponseStream.RequestOutcome
  import ResponseStream.respond
  import ResponseStream.thenRespond
  private val id                           = RequestID.Num(1)
  private val bytes                        = """{"jsonrpc":"2.0","id":1,"result":42}""".getBytes("UTF-8")
  private val end                          = Fixtures.bodyEnd(bytes, id)
  private val head: ResponseFrame.Header   = ResponseFrame.Header(Chunk.empty, IDContext.Pending)
  private val prefix: ResponseFrame.Header =
    ResponseFrame.Header(Chunk.array("{broken".getBytes("UTF-8")), IDContext.Absent)

  test("an empty response fails the request and cannot be encoded as a single object") {
    for
      outcome <- Deferred[IO, RequestOutcome]
      _       <- ResponseStream.empty.observeRequest(_ => false)(outcome.complete(_).void).drain
      result  <- outcome.get
      encoded <- ResponseStream.empty.encode(Shape.Single).compile.drain.attempt
    yield
      assertEquals(result, RequestOutcome.Failed)
      assert(encoded.isLeft)
  }

  test("a batch without its closing bracket fails even between objects") {
    val json  = s"[${new String(bytes, "UTF-8")},"
    val input = Stream.emits(json.getBytes("UTF-8"))
    ResponseStream.decode(input, Version.V2, None).completions.attempt.compile.toList.map { events =>
      assertEquals(events.map(_.isRight), List(true, false))
    }
  }

  test("a cut after a null-ID error reports the failure without appending a second reply") {
    val request = RequestBody.single(Fixtures.mkJrpcRequest("getblockcount"))
    val error   = """{"id":null,"error":{"code":-32700,"message":"parse error"}}"""
    val input   = Stream.emits(s"[$error".getBytes("UTF-8"))
    for
      reported <- Deferred[IO, List[RequestID]]
      response = ResponseStream.decode(input, Version.V2, None).recoverBetweenObjects(request) { (_, pending) =>
        reported.complete(pending).void.thenRespond(ResponseStream.errors(pending, JrpcErrors.internalError("cut")))
      }
      wire <- response.encode(Shape.Single).compile.toList
      ids  <- reported.tryGet
    yield
      assertEquals(ids, Some(List.empty[RequestID]))
      assertEquals(new String(wire.flatMap(_.toList).toArray, "UTF-8"), error)
  }

  test("error data exceeding the buffer streams before a late error code") {
    val start                          = """{"id":1,"error":{"data":["""
    val limit                          = ResponseBufferLimit.fromBytes(start.length).fold(fail(_), identity)
    val input                          = Stream.emits(start.getBytes("UTF-8")) ++ Stream.emit('1'.toByte)
    val tail                           = """],"code":-32000,"message":"late"}}"""
    def decode(rest: Stream[IO, Byte]) = ResponseStream.decode(input ++ rest, Version.V2, None, limit)
    for
      first <- TestStream
        .inspect(decode(Stream.raiseError[IO](new IllegalStateException("waited for code"))))
        .take(1)
        .compile
        .lastOrError
      frames <- TestStream.inspect(decode(Stream.emits(tail.getBytes("UTF-8")))).compile.toList
    yield
      assert(first.isInstanceOf[ResponseFrame.ErrorHeader])
      assertEquals(first.byteSize, start.length + 1)
      assertEquals(new String(frames.flatMap(_.bytes.toList).toArray, "UTF-8"), start + "1" + tail)
      assertEquals(frames.collect { case ResponseFrame.ErrorBodyEnd(_, _, err) => err.code }, List(Some(-32000)))
  }

  test("an observer failure preserves every preceding completion at any chunk boundary") {
    val error  = ResponseFrame.lobsterErrorResponse(id, JrpcErrors.internalError("second"))
    val boom   = new IllegalStateException("observer")
    val frames = List(end, error, end)
    (0 to frames.size).toList.traverse_ { at =>
      val input    = TestStream(Stream.emits(frames.take(at)) ++ Stream.emits(frames.drop(at)))
      val observed = input.observeCompleted {
        case _: ResponseStream.Completion.Success => IO.unit
        case _: ResponseStream.Completion.Failure => IO.raiseError(boom)
      }
      TestStream.inspect(observed).attempt.compile.toList.map { output =>
        assertEquals(output, List(Right(end), Left(boom)), s"split at $at")
      }
    }
  }

  test("shared completion tracking preserves observer order and committed prefixes at every split") {
    val error  = ResponseFrame.lobsterErrorResponse(id, JrpcErrors.internalError("second"))
    val frames = List(head, end, error, end)
    val boom   = new IllegalStateException("observer")
    type Observer = ResponseStream.Completion => IO[Unit]
    (0 to frames.size).toList.traverse_ { at =>
      val input = TestStream(Stream.emits(frames.take(at)) ++ Stream.emits(frames.drop(at)))
      List(None, Some("metrics"), Some("logs")).traverse_ { failure =>
        def run(attach: (Observer, Observer) => ResponseStream) =
          IO.ref(List.empty[(String, ResponseStream.Completion)]).flatMap { seen =>
            def observer(name: String): Observer = event =>
              seen.update(_ :+ (name -> event)) *>
                IO.raiseWhen(failure.contains(name) && event.isInstanceOf[ResponseStream.Completion.Failure])(boom)
            val response = attach(observer("metrics"), observer("logs"))
            TestStream.inspect(response).chunks.attempt.compile.toList.product(seen.get)
          }
        for
          chained <- run((a, b) => input.observeCompleted(a).observeCompleted(b))
          shared  <- run((a, b) => input.observeCompleted(a, b))
        yield assertEquals(shared, chained, s"split at $at, failure: $failure")
      }
    }
  }

  test("cancelling a completion observer releases the source once without running the next observer") {
    Supervisor[IO].use { supervisor =>
      for
        started  <- Deferred[IO, Unit]
        releases <- IO.ref(0)
        logged   <- IO.ref(false)
        input    = TestStream(Stream.emit(end)).onFinalize(releases.update(_ + 1))
        observed = input.observeCompleted(_ => started.complete(()).void *> IO.never, _ => logged.set(true))
        fiber  <- supervisor.supervise(observed.drain)
        _      <- started.get
        before <- releases.get
        _      <- fiber.cancel
        after  <- releases.get
        seen   <- logged.get
      yield
        assertEquals(before, 0)
        assertEquals(after, 1)
        assert(!seen)
    }
  }

  test("a decoded response can be reused after stopping mid-string and merged with itself") {
    val json          = """{"jsonrpc":"2.0","id":1,"result":"hello"}"""
    val (first, last) = json.splitAt(json.indexOf("llo"))
    val input = Stream.chunk(Chunk.array(first.getBytes("UTF-8"))) ++ Stream.chunk(Chunk.array(last.getBytes("UTF-8")))
    val response = ResponseStream.decode(input, Version.V2, None)
    for
      header <- TestStream.inspect(response).take(1).compile.lastOrError
      _ = assertEquals(header.bytes.toList, first.getBytes("UTF-8").toList)
      replay <- response.collectSuccessful(1024).compile.toList
      both   <- ResponseStream.merge(List(response, response)).collectSuccessful(1024).compile.toList
    yield
      assertEquals(replay.map(r => new String(r.bytes, "UTF-8")), List(json))
      assertEquals(both.map(r => new String(r.bytes, "UTF-8")), List(json, json))
  }

  test("collection and encoding reuse contiguous slices of a complete response") {
    (0 to bytes.length).toList.traverse_ { at =>
      val chunk    = Chunk.ArraySlice(bytes)
      val input    = Stream.chunk(chunk.take(at)) ++ Stream.chunk(chunk.drop(at))
      val response = ResponseStream.decode(input, Version.V2, None)
      for
        hit  <- response.collectSuccessful(bytes.length.toLong).compile.lastOrError
        wire <- response.encode(Shape.Single).compile.toList
      yield
        assert(hit.bytes eq bytes, s"cache split at $at")
        assertEquals(wire.flatMap(_.toList), bytes.toList)
        assert(wire.forall(_.toArraySlice.values eq bytes), s"wire split at $at")
    }
  }

  test("a batch slice stays shared on the wire but the cache retains only its object") {
    val batch    = s"[${new String(bytes, "UTF-8")}]".getBytes("UTF-8")
    val response = ResponseStream.decode(Stream.chunk(Chunk.ArraySlice(batch)), Version.V2, None)
    for
      hit  <- response.collectSuccessful(bytes.length.toLong).compile.lastOrError
      wire <- response.encode(Shape.Single).compile.lastOrError
    yield
      assertEquals(hit.bytes.toList, bytes.toList)
      assert(wire.toArraySlice.values eq batch)
      assertEquals(wire.toArraySlice.offset, 1)
      assertEquals(wire.toList, bytes.toList)
  }

  test("collection skips gaps between slices of the same array") {
    val at     = bytes.length / 2
    val padded = bytes.take(at) ++ Array(0.toByte) ++ bytes.drop(at)
    val chunk  = Chunk.ArraySlice(padded)
    val frames = List(ResponseFrame.Header(chunk.take(at), IDContext.Pending), end.copy(chunk = chunk.drop(at + 1)))
    TestStream(Stream.emits(frames)).collectSuccessful(bytes.length.toLong).compile.lastOrError.map { hit =>
      assertEquals(hit.bytes.toList, bytes.toList)
    }
  }

  private val stored = """{"jsonrpc":"2.0","result":42}""".getBytes("UTF-8")

  test("cache fills reject shifted, partial and nested ID slices before removal") {
    val json = """{"result":{"id":7},"id":72}""".getBytes("UTF-8")
    val from = json.length - 8
    val to   = json.length - 1
    List((11, 17), (from - 1, to), (from + 1, to), (from, to - 1), (from, to + 1)).foreach { (start, stop) =>
      val ctx = IDContext(RequestID.Num(72), start, stop)
      val hit = new ResponseStream.Collected(Vector(ResponseFrame.BodyEnd(Chunk.array(json), ctx)), ctx)
      assertEquals(hit.materialize, None)
    }
  }

  test("a materialized hit emits the ID and the shared body in one frame chunk") {
    val replay = ResponseStream.Materialized(Chunk.array(stored)).replay(id)
    TestStream.inspect(replay).chunks.compile.toList.map { chunks =>
      assertEquals(chunks.map(_.size), List(2))
      assert(chunks.head(0).isInstanceOf[ResponseFrame.Header])
      assert(chunks.head(1).isInstanceOf[ResponseFrame.BodyEnd])
      assert(chunks.head(1).bytes.toArraySlice.values eq stored)
    }
  }

  test("a replay interrupted after the prefix cannot count as a successful response") {
    val hit       = ResponseStream.Materialized(Chunk.array(stored), Some("node"))
    val replay    = hit.replay(RequestID.Num(99))
    val truncated = TestStream(TestStream.inspect(replay).takeThrough(_.bytes.isEmpty))
    for
      first <- truncated.encode(Shape.Single).take(1).compile.lastOrError
      saved <- truncated.collectSuccessful(1024).compile.toList
      ended <- truncated.encode(Shape.Single).compile.drain.attempt
      full  <- replay.collectSuccessful(1024).compile.lastOrError
    yield
      assertEquals(new String(first.toArray, "UTF-8"), "{\"id\":99,")
      assertEquals(saved, Nil)
      assert(ended.isLeft)
      assertEquals(full.upstream, Some("node"))
      assertEquals(full.id, IDContext(RequestID.Num(99), 1, 8))
  }

  test("batch replay shares the same stored bytes after each ID") {
    val hit        = ResponseStream.Materialized(Chunk.array(stored))
    val other      = RequestID.Num(99)
    val hits       = ResponseStream.concat(List(hit.replay(id), hit.replay(other)))
    val duplicates =
      hit.replay(id).replayForDuplicates(id, List(other), ResponseBufferLimit.default)(ResponseStream.empty)
    List(hits, duplicates).traverse_ { batch =>
      batch.encode(Shape.Multiple).compile.toList.map { parts =>
        val shared = parts.map(_.toArraySlice).filter(_.values eq stored)
        assertEquals(shared.map(_.size), List(stored.length - 1, stored.length - 1))
        val original = """{"id":1,"jsonrpc":"2.0","result":42}"""
        val changed  = original.replace("\"id\":1", "\"id\":99")
        assertEquals(new String(Chunk.concat(parts).toArray, "UTF-8"), s"[$original,$changed]")
      }
    }
  }

  test("collected replay uses the supplied byte limit for a fragmented trailing ID") {
    val raw           = """{"result":42,"id":1}""".getBytes("UTF-8")
    val (left, right) = raw.splitAt(raw.length - 2)
    val frames        = List(
      ResponseFrame.Header(Chunk.array(left), IDContext.Pending),
      Fixtures.bodyEnd(raw, id).copy(chunk = Chunk.array(right))
    )
    def limit(n: Int) = ResponseBufferLimit.fromBytes(n.toLong).fold(fail(_), identity)
    for
      hit      <- TestStream(Stream.emits(frames)).collectSuccessful(raw.length.toLong).compile.lastOrError
      rejected <- hit.replay(RequestID.Num(9), limit(raw.length - 1)).drain.attempt
      wire     <- hit.replay(RequestID.Num(9), limit(raw.length)).encode(Shape.Single).compile.lastOrError
    yield
      assert(rejected.left.exists(_.getMessage.contains("maxResponseBufferBytes")))
      assertEquals(new String(wire.toArray, "UTF-8"), """{"result":42,"id":9}""")
  }

  test("rewriting an ID across two arrays keeps the original prefix and suffix") {
    val ctx           = Fixtures.idContextOf(bytes, id)
    val (left, right) = bytes.splitAt(ctx.from + 2)
    val frames = List(ResponseFrame.Header(Chunk.array(left), IDContext.Pending), end.copy(chunk = Chunk.array(right)))
    for
      hit  <- TestStream(Stream.emits(frames)).collectSuccessful(bytes.length.toLong).compile.lastOrError
      wire <- hit.replay(RequestID.Num(99)).encode(Shape.Single).compile.lastOrError
    yield
      assertEquals(new String(wire.toArray, "UTF-8"), """{"jsonrpc":"2.0","id":99,"result":42}""")
      wire match
        case parts: Chunk.Queue[Byte] =>
          assert(parts.chunks.head.toArraySlice.values eq left)
          assert(parts.chunks.last.toArraySlice.values eq right)
        case _ => fail("expected the original slices around the replacement ID")
  }

  test("chunk boundaries cannot change collected bytes, upstream or metrics after an interrupted object") {
    val frames = List(prefix.copy(upstream = Some("discarded")), head.copy(upstream = Some("node")), end)
    (0 to frames.size).toList.traverse_ { at =>
      val s = TestStream(Stream.emits(frames.take(at)) ++ Stream.emits(frames.drop(at)))
      for
        seen      <- IO.ref(List.empty[ResponseStream.Completion])
        hits      <- s.observeCompleted(c => seen.update(c :: _)).collectSuccessful(bytes.length.toLong).compile.toList
        completed <- seen.get
        small     <- s.collectSuccessful(bytes.length.toLong - 1).compile.toList
      yield
        assertEquals(completed, List(ResponseStream.Completion.Success(end.id, bytes.length.toLong)))
        assertEquals(hits.map(_.id.value), List(id))
        assertEquals(hits.head.bytes.toList, bytes.toList)
        assertEquals(hits.head.upstream, Some("node"))
        assertEquals(small.size, 0)
    }
  }

  test("orphan bodies and conflicting IDs invalidate the entire object, including its tail") {
    val orphan     = ResponseFrame.Body(Chunk.empty, IDContext.Pending)
    val wrong      = ResponseFrame.Body(Chunk.empty, IDContext(RequestID.Num(2), 0, 0))
    val identified = ResponseFrame.Header(Chunk.empty, end.id)
    List(List(orphan, end), List(head, wrong, end), List(identified, wrong, end)).traverse_ { frames =>
      TestStream(Stream.emits(frames)).collectSuccessful(1024L).compile.toList.map(hits => assert(hits.isEmpty))
    }
  }

  test("collection preserves repeated IDs and yields a complete object before EOF") {
    val one   = TestStream(Stream.emit(end))
    val never = TestStream(Stream.exec(IO.never))
    (one ++ one ++ never).collectSuccessful(1024L).take(2).compile.toList.map { hits =>
      assertEquals(hits.map(_.id.value), List(id, id))
    }
  }

  test("replacement groups adjacent selected values across chunks and preserves unselected errors") {
    val error   = ResponseFrame.lobsterErrorResponse(id, JrpcErrors.internalError("error"))
    val unknown = error.copy(id = IDContext.Absent)
    val frames  = List(error, error, unknown, error, end)
    (0 to frames.size).toList.traverse_ { at =>
      val s = TestStream(Stream.emits(frames.take(at)) ++ Stream.emits(frames.drop(at)))
      for
        seen <- IO.ref(List.empty[List[Int]])
        replaced = s.replaceAdjacentErrors(_ => true, error.byteSize.toLong) {
          case (_: IDContext.Found, _) => Some(42)
          case _                       => None
        }(values => seen.update(_ :+ values.toList).thenRespond(TestStream(Stream.emit(end))))
        output <- TestStream.inspect(replaced).compile.toList
        groups <- seen.get
      yield
        assertEquals(output, List(end, unknown, end, end))
        assertEquals(groups, List(List(42, 42), List(42)))
    }
  }

  test("an oversized error flushes the held prefix immediately and cannot be replaced later") {
    val error                      = ResponseFrame.lobsterErrorResponse(id, JrpcErrors.internalError("error"))
    val h                          = ResponseFrame.ErrorHeader(error.chunk.take(1), error.error)
    val b                          = ResponseFrame.ErrorBody(error.chunk.drop(1).take(1), error.error)
    val e                          = error.copy(chunk = error.chunk.drop(2))
    def replace(s: ResponseStream) =
      s.replaceAdjacentErrors(_ => true, 1L)((_, _) => Some(()))(_ => ResponseStream.empty)
    val start = Stream.emit(h) ++ Stream.emit(b)
    for
      early <- TestStream.inspect(replace(TestStream(start ++ Stream.exec(IO.never)))).take(2).compile.toList
      full  <- TestStream.inspect(replace(TestStream(start ++ Stream.emit(e)))).compile.toList
    yield
      assertEquals(early, List(h, b))
      assertEquals(full, List(h, b, e))
  }

  test("neither an interrupted candidate nor a truncated replacement can consume the next response") {
    val error                      = ResponseFrame.lobsterErrorResponse(id, JrpcErrors.internalError("error"))
    val h                          = ResponseFrame.ErrorHeader(error.chunk.take(1), error.error)
    def replace(s: ResponseStream) =
      s.replaceAdjacentErrors(_ => true, 1024L)((_, _) => Some(()))(_ => TestStream(Stream.emit(prefix)))
    List(h, error).traverse_ { first =>
      replace(TestStream(Stream.emit(first) ++ Stream.emit(end))).drain.attempt.map(result => assert(result.isLeft))
    }
  }

  test("completions reject a truncated tail after a successful object") {
    TestStream(Stream.emit(end) ++ Stream.emit(prefix)).completions.compile.last.attempt.map(r => assert(r.isLeft))
  }

  test("the wire rejects a truncated object and a second header after output has started") {
    List(List(prefix), List(prefix, head, end)).traverse_ { frames =>
      val wire = TestStream(Stream.emits(frames).flatMap(f => Stream.emit(f))).encode(Shape.Multiple)
      wire.compile.drain.attempt.map(r => assert(r.isLeft))
    }
  }

  test("single output rejects a second complete response in the same or a later chunk") {
    List(Stream.emits(List(end, end)), Stream.emit(end) ++ Stream.emit(end)).traverse_ { frames =>
      val s = TestStream(frames)
      for
        single <- s.encode(Shape.Single).compile.drain.attempt
        _      <- s.encode(Shape.Multiple).compile.drain
      yield assert(single.isLeft)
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
          seen     <- s.observeRequest(_ => false)(o => outcomes.update(o :: _)).collectSuccessful(1024).compile.toList
          result   <- outcomes.get
        yield
          assertEquals(result, List(RequestOutcome.Failed))
          assertEquals(seen.map(_.bytes.toList), List.fill(frames.count(_ == end))(bytes.toList))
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
