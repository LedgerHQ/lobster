// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import fs2.concurrent.SignallingRef
import io.circe.parser.parse
import java.io.IOException
import java.nio.charset.StandardCharsets.UTF_8
import lobster.*
import lobster.core.Singleflight
import lobster.core.Singleflight.FlightWriter
import lobster.core.Singleflight.Result
import lobster.response.FlightRouter.*
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Random

class FlightRouterTest extends CatsEffectSuite:

  private val noopWriter: FlightWriter[ResponseFrame] = new FlightWriter[ResponseFrame]:
    def publish(a: ResponseFrame): IO[Unit] = IO.unit
    def evict: IO[Unit]                     = IO.unit
    def complete: IO[Unit]                  = IO.unit
    def fail(err: Throwable): IO[Unit]      = IO.unit
    def abort: IO[Unit]                     = IO.unit
    def subscribers: Stream[IO, Int]        = Stream.empty

  private def targetFor(id: Int): Target =
    Target(RequestID.Num(id), noopWriter)

  private def headerWithId(id: Int): ResponseFrame.Header =
    val bytes = s"""{"jsonrpc":"2.0","id":$id,"result":""".getBytes(UTF_8)
    ResponseFrame.Header(Chunk.array(bytes), Fixtures.idContextOf(bytes, RequestID.Num(id)))

  private def headerWithInvalidBounds(id: Int): ResponseFrame.Header =
    val str = s"""{"jsonrpc":"2.0","id":$id,"result":"""
    ResponseFrame.Header(Chunk.array(str.getBytes(UTF_8)), IDContext(RequestID.Num(id), 0, str.length + 50))

  private val headerWithoutId: ResponseFrame.Header =
    ResponseFrame.Header(Chunk.array("""{"jsonrpc":"2.0","result":""".getBytes(UTF_8)), IDContext.Pending)

  private def body(s: String = "\"0x1\""): ResponseFrame.Body =
    ResponseFrame.Body(Chunk.array(s.getBytes(UTF_8)), IDContext.Pending)

  private def bodyEnd(id: Option[Int]): ResponseFrame.BodyEnd =
    val bytes = id match
      case Some(n) => s"""{"jsonrpc":"2.0","id":$n,"result":"0x1"}""".getBytes(UTF_8)
      case None    => """"0x1"}""".getBytes(UTF_8)
    val ctx: IDContext.Final = id.fold(IDContext.Absent)(n => Fixtures.idContextOf(bytes, RequestID.Num(n)))
    ResponseFrame.BodyEnd(Chunk.array(bytes), ctx, None)

  /**
   * Closing fragment for [[headerWithId]] carrying the assembled object's [[IDContext]].
   */
  private def bodyEndForHeader(id: Int): ResponseFrame.BodyEnd =
    val bytes = """"0x1"}""".getBytes(UTF_8)
    val full  = headerWithId(id).bytes.toArray ++ bytes
    ResponseFrame.BodyEnd(Chunk.array(bytes), Fixtures.idContextOf(full, RequestID.Num(id)), None)

  /**
   * Closing fragment for [[headerWithoutId]] carrying an ID-last field with bounds over the assembled object.
   */
  private def bodyEndFragment(id: Int): ResponseFrame.BodyEnd =
    val bytes = s""""0x1","id":$id}""".getBytes(UTF_8)
    val full  = headerWithoutId.bytes.toArray ++ bytes
    ResponseFrame.BodyEnd(Chunk.array(bytes), Fixtures.idContextOf(full, RequestID.Num(id)), None)

  private val errCtx = ErrorContext(ErrorSource.Node, Some(-32700), Some("parse error"))

  private val errorHeader: ResponseFrame.ErrorHeader =
    ResponseFrame.ErrorHeader(Chunk.array("""{"jsonrpc":"2.0","error":{""".getBytes(UTF_8)), errCtx)

  private val errorBody: ResponseFrame.ErrorBody =
    ResponseFrame.ErrorBody(Chunk.array(""""code":-32700,"message":"parse"}""".getBytes(UTF_8)), errCtx)

  private def errorBodyEnd(id: Option[Int]): ResponseFrame.ErrorBodyEnd =
    val bytes = id match
      case Some(n) => s"""{"jsonrpc":"2.0","id":$n,"error":{"code":-32000,"message":"boom"}}""".getBytes(UTF_8)
      case None    => """{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}""".getBytes(UTF_8)
    val ctx: IDContext.Final = id.fold(IDContext.Absent)(n => Fixtures.idContextOf(bytes, RequestID.Num(n)))
    ResponseFrame.ErrorBodyEnd(Chunk.array(bytes), ctx, errCtx)

  /**
   * Closing fragment for [[errorHeader]] (or [[errorHeader]] + [[errorBody]]).
   */
  private def errorBodyEndFragment(id: Option[Int], afterBody: Boolean = false): ResponseFrame.ErrorBodyEnd =
    val prefix = if afterBody then "" else """"code":-32000,"message":"boom"}"""
    val bytes  = id match
      case Some(n) => s"""$prefix,"id":$n}""".getBytes(UTF_8)
      case None    => s"""$prefix,"id":null}""".getBytes(UTF_8)
    val full =
      errorHeader.bytes.toArray ++ (if afterBody then errorBody.bytes.toArray else Array.emptyByteArray) ++ bytes
    val ctx: IDContext.Final = id.fold(IDContext.Absent)(n => Fixtures.idContextOf(full, RequestID.Num(n)))
    ResponseFrame.ErrorBodyEnd(Chunk.array(bytes), ctx, errCtx)

  private def assertValidJsonWithId(bytes: Array[Byte], expectedId: Int): Unit =
    val raw  = new String(bytes, UTF_8)
    val json = parse(raw).fold(err => fail(s"invalid JSON '$raw': $err"), identity)
    assert(json.isObject, s"expected JSON object, got: $raw")
    assertEquals(json.hcursor.downField("id").as[Int], Right(expectedId), s"unexpected id in $raw")

  private def runAll(
      targets: List[Target],
      events: List[Event],
      maxBytes: Long = 1024L,
      shouldStore: Boolean = true
  ): (RouterState, List[Action]) =
    val init = RouterState.initial(targets.map(t => t.id -> t).toMap)
    events.foldLeft((init, List.empty[Action])) { case ((st, acc), ev) =>
      val (next, acts) = FlightRouter.transition(st, ev, maxBytes, shouldStore)
      (next, acc ++ acts)
    }

  private def terminalTargetOf(action: Action): Option[Target] = action match
    case Action.Complete(t) => Some(t)
    case Action.Fail(t, _)  => Some(t)
    case _                  => None

  private def checkRewriteOverflow(frames: List[ResponseFrame], maxBytes: Long, pauseAfter: Int): IO[Unit] =
    val leader = Singleflight.Request("key", RequestID.Num(1))
    val other  = Singleflight.Request("key", RequestID.Num(2))

    val limit          = ResponseBufferLimit.fromBytes(maxBytes).fold(fail(_), identity)
    val (prefix, tail) = frames.splitAt(pauseAfter)
    FlightRouter.resource[String](limit).use { router =>
      Deferred[IO, Unit].flatMap { release =>
        val input = Stream.emits(prefix) ++ Stream.exec(release.get) ++ Stream.emits(tail)
        router
          .run(List(leader, leader, other)) { targets =>
            FlightRouter.route(targets, TestStream(input), 4096L, false, (_, _, _, _) => IO.unit, limit.bytes)
          }
          .use {
            case List(Result.Fill(original), Result.Joined(_, unchanged), Result.Joined(_, rewritten)) =>
              for
                failure <- rewritten.drain.attempt.timeout(3.seconds)
                _       <- release.complete(())
                first   <- TestStream.inspect(original).compile.toList
                same    <- TestStream.inspect(unchanged).compile.toList
              yield
                assert(failure.left.exists {
                  case e: IOException => e.getMessage.contains(s"maxResponseBufferBytes=$maxBytes")
                  case _              => false
                })
                assertEquals(first, frames)
                assertEquals(same, frames)
            case _ => fail("expected one producer and two attached callers")
          }
      }
    }

  test("an oversized streamed error fails only the ID rewriter before the final frame arrives") {
    val frames = List(errorHeader, errorBody, errorBodyEndFragment(Some(1), afterBody = true))
    checkRewriteOverflow(frames, errorHeader.byteSize - 1L, 1) *> checkRewriteOverflow(frames, errorHeader.byteSize, 2)
  }

  private val pendingPrefix = """{"result":42,"""
  private val pendingMember = """"extra":true,"""
  private val lateId        = """"id":1}"""

  private def decodeParts(parts: String*): Stream[IO, ResponseFrame] =
    Stream.emits(parts).flatMap(s => Stream.chunk(Chunk.array(s.getBytes(UTF_8)))).through(TestStream.decode)

  test("a joined caller rejects an oversized first pending frame before reading more") {
    decodeParts(pendingPrefix, pendingMember, lateId).compile.toList.flatMap { frames =>
      checkRewriteOverflow(frames, pendingPrefix.length - 1L, 1)
    }
  }

  test("a joined caller bounds successive pending frames before the ID arrives") {
    decodeParts(pendingPrefix, pendingMember, lateId).compile.toList.flatMap { frames =>
      checkRewriteOverflow(frames, pendingPrefix.length, 2) *>
        checkRewriteOverflow(frames, (pendingPrefix + pendingMember + lateId).length - 1L, 3)
    }
  }

  test("rewriteId permits exact fits and streams large frames that do not need buffering") {
    def check(max: Long, parts: String*) =
      val limit = ResponseBufferLimit.fromBytes(max).fold(fail(_), identity)
      decodeParts(parts*).through(rewriteId[IO](RequestID.Num(1), RequestID.Num(2), limit)).compile.toVector.map {
        out =>
          assertValidJsonWithId(Chunk.concat(out.map(_.bytes)).toArray, 2)
      }
    val large = "1," * 100
    check((pendingPrefix + pendingMember + lateId).length, pendingPrefix, pendingMember, lateId) *>
      check(1, s"""{"id":1,"result":[$large""", "2]}") *>
      check(1, s"""{"result":[$large""", "2]," + lateId) *>
      check(pendingPrefix.length, pendingPrefix, s""""extra":[$large""", "2],", lateId)
  }

  test("Header with known mismatched id must NOT hijack soleTarget") {
    val t1   = targetFor(1)
    val init = RouterState.initial(Map(t1.id -> t1))

    val (next, actions) =
      FlightRouter.transition(init, Event.Frame(headerWithId(999)), maxBytes = 1024L, shouldStore = true)

    assertEquals(
      next,
      RouterState.Active(ObjectPhase.Skipping, Map(t1.id -> t1), EofFallback.Truncated, singleTarget = true)
    )
    assertEquals(actions, Nil)
  }

  test("standalone BodyEnd with known mismatched id must NOT hijack soleTarget") {
    val t1   = targetFor(1)
    val init = RouterState.initial(Map(t1.id -> t1))

    val (next, actions) =
      FlightRouter.transition(init, Event.Frame(bodyEnd(Some(999))), maxBytes = 1024L, shouldStore = true)

    assertEquals(next, init)
    assertEquals(actions, Nil)
  }

  test(
    "null-ID error keeps unanswered targets live so subsequent valid response for id=2 succeeds, then id=1 gets error at Eof"
  ) {
    val t1  = targetFor(1)
    val t2  = targetFor(2)
    val err = errorBodyEnd(None)
    val ok2 = bodyEnd(Some(2))

    val (finalState, actions) = runAll(
      List(t1, t2),
      List(Event.Frame(err), Event.Frame(ok2), Event.Eof)
    )

    assertEquals(finalState, RouterState.Closed)
    // t2 receives its valid response and is stored
    assert(actions.exists { case Action.Store(t, _, _, _) => t == t2; case _ => false })
    assert(actions.contains(Action.Publish(t2, ok2)))
    assert(actions.contains(Action.Complete(t2)))
    assert(!actions.contains(Action.Publish(t2, err)))
    // t1 (unanswered at Eof) receives the null-ID error and completes
    assert(actions.contains(Action.Evict(t1)))
    assert(actions.contains(Action.Publish(t1, err)))
    assert(actions.contains(Action.Complete(t1)))
  }

  test("multi-frame null-ID error in multi-target batch applies to all unanswered targets at Eof") {
    val t1     = targetFor(1)
    val t2     = targetFor(2)
    val errEnd = errorBodyEnd(None)

    val (finalState, actions) = runAll(
      List(t1, t2),
      List(Event.Frame(errorHeader), Event.Frame(errorBody), Event.Frame(errEnd), Event.Eof)
    )

    assertEquals(finalState, RouterState.Closed)
    for t <- List(t1, t2) do
      assert(actions.contains(Action.Evict(t)))
      assert(actions.contains(Action.Publish(t, errorHeader)))
      assert(actions.contains(Action.Publish(t, errorBody)))
      assert(actions.contains(Action.Publish(t, errEnd)))
      assert(actions.contains(Action.Complete(t)))
  }

  test("ID-last Header with soleTarget streams directly without buffering") {
    val t1   = targetFor(1)
    val init = RouterState.initial(Map(t1.id -> t1))

    val (next, actions) =
      FlightRouter.transition(init, Event.Frame(headerWithoutId), maxBytes = 1024L, shouldStore = true)

    next match
      case RouterState.Active(ObjectPhase.StreamingResult(t, _), rem, _, _) =>
        assertEquals(t, t1)
        assertEquals(rem, Map(t1.id -> t1))
      case other => fail(s"expected Active(StreamingResult), got $other")
    assertEquals(actions, List(Action.Publish(t1, headerWithoutId)))
  }

  test("standalone BodyEnd in Idle stores, publishes, completes, and removes target") {
    val t1  = targetFor(1)
    val end = bodyEnd(Some(1))

    val (finalState, actions) = runAll(List(t1), List(Event.Frame(end), Event.Eof))

    assertEquals(finalState, RouterState.Closed)
    assert(actions.exists(_.isInstanceOf[Action.Store]))
    assert(actions.contains(Action.Publish(t1, end)))
    assert(actions.contains(Action.Complete(t1)))
    assert(!actions.exists(_.isInstanceOf[Action.Fail]))
  }

  test("Closed is an absorbing sink state: post-Eof events emit no actions") {
    val t1          = targetFor(1)
    val (closed, _) = runAll(List(t1), List(Event.Eof))
    assertEquals(closed, RouterState.Closed)

    val postEvents = List(
      Event.Frame(headerWithId(1)),
      Event.Frame(body()),
      Event.Frame(bodyEnd(Some(1))),
      Event.Eof,
      Event.UpstreamError(new IOException("late"))
    )
    for ev <- postEvents do
      val (next, acts) = FlightRouter.transition(closed, ev, maxBytes = 1024L, shouldStore = true)
      assertEquals(next, RouterState.Closed)
      assertEquals(acts, Nil)
  }

  test("shouldStore = false (ttl = 0s) still emits Evict when response exceeds maxBytes") {
    val t1  = targetFor(1)
    val hdr = headerWithId(1)
    val big = body("x" * 100)
    val end = bodyEnd(Some(1))

    val (finalState, actions) = runAll(
      List(t1),
      List(Event.Frame(hdr), Event.Frame(big), Event.Frame(end), Event.Eof),
      maxBytes = 64L,
      shouldStore = false
    )

    assertEquals(finalState, RouterState.Closed)
    assert(actions.contains(Action.Evict(t1)), s"expected Evict, got $actions")
    assert(!actions.exists(_.isInstanceOf[Action.Store]))
    assert(actions.contains(Action.Complete(t1)))
  }

  test("property: every random event sequence satisfies all state-machine invariants") {
    val rng        = new Random(42L)
    val t1         = targetFor(1)
    val t2         = targetFor(2)
    val t3         = targetFor(3)
    val allTargets = List(t1, t2, t3)

    val framePool: Vector[ResponseFrame] = Vector(
      headerWithId(1),
      headerWithId(2),
      headerWithId(3),
      headerWithId(999),
      headerWithInvalidBounds(999),
      headerWithoutId,
      body("x" * 10),
      body("y" * 200),
      bodyEnd(Some(1)),
      bodyEnd(Some(2)),
      bodyEnd(Some(3)),
      bodyEnd(Some(999)),
      bodyEnd(None),
      errorHeader,
      errorBody,
      errorBodyEnd(Some(1)),
      errorBodyEnd(Some(2)),
      errorBodyEnd(None)
    )

    val terminals: Vector[Event] = Vector(
      Event.Eof,
      Event.UpstreamError(new IOException("upstream boom"))
    )

    // Structural framing invariant (not JSON syntax): completed objects must follow valid frame sequences.
    def isWellFormedObject(frames: List[ResponseFrame]): Boolean =
      frames match
        case Nil                                 => false
        case List(_: ResponseFrame.BodyEnd)      => true
        case List(_: ResponseFrame.ErrorBodyEnd) => true
        case (_: ResponseFrame.Header) :: rest   =>
          rest.nonEmpty &&
          rest.init.forall(_.isInstanceOf[ResponseFrame.Body]) &&
          rest.last.isInstanceOf[ResponseFrame.BodyEnd]
        case (_: ResponseFrame.ErrorHeader) :: rest =>
          rest.nonEmpty &&
          rest.init.forall(_.isInstanceOf[ResponseFrame.ErrorBody]) &&
          rest.last.isInstanceOf[ResponseFrame.ErrorBodyEnd]
        case _ => false

    for trial <- 1 to 500 do
      val targetCount = 1 + rng.nextInt(3)
      val targets     = allTargets.take(targetCount)
      val seqLen      = rng.nextInt(25)
      val frames      = List.fill(seqLen)(Event.Frame(framePool(rng.nextInt(framePool.size))))
      val term        = terminals(rng.nextInt(terminals.size))
      val maxBytes    = if rng.nextBoolean() then 64L else 4096L
      val shouldStore = rng.nextBoolean()

      val (finalState, actions) = runAll(targets, frames :+ term, maxBytes, shouldStore)

      // Invariant 1: final state is Closed
      assertEquals(finalState, RouterState.Closed, s"trial $trial did not reach Closed")

      // Invariant 2: every target receives EXACTLY 1 terminal action (Complete / Fail / Abort)
      val terminalCounts = actions.flatMap(terminalTargetOf).groupBy(identity).view.mapValues(_.size).toMap
      for t <- targets do
        assertEquals(
          terminalCounts.getOrElse(t, 0),
          1,
          s"trial $trial: target ${t.id} expected 1 terminal action, got ${terminalCounts.getOrElse(t, 0)}"
        )

      // Invariant 3: zero ID hijack — a target never receives a frame carrying a different known ID
      for case Action.Publish(t, f) <- actions do
        val frameId = f match
          case ResponseFrame.Header(_, ctx: IDContext.Found)          => Some(ctx.value)
          case ResponseFrame.Body(_, ctx: IDContext.Found)            => Some(ctx.value)
          case ResponseFrame.BodyEnd(_, ctx: IDContext.Found, _)      => Some(ctx.value)
          case ResponseFrame.ErrorBodyEnd(_, ctx: IDContext.Found, _) => Some(ctx.value)
          case _                                                      => None
        frameId.foreach { fid =>
          assertEquals(fid, t.id, s"trial $trial: target ${t.id} received frame with wrong id $fid")
        }

      // Invariant 4: Store is never emitted when shouldStore = false or totalBytes > maxBytes
      for case Action.Store(_, _, totalBytes, _) <- actions do
        assert(shouldStore, s"trial $trial: Store emitted with shouldStore = false")
        assert(totalBytes <= maxBytes, s"trial $trial: Store emitted with totalBytes=$totalBytes > maxBytes=$maxBytes")

      // Invariant 5: Every target ending in Complete(t) published a single well-formed JSON object,
      // received no actions after its terminal action, and emitted Evict if non-error bytes > maxBytes
      for t <- targets do
        val tActions = actions.filter {
          case Action.Evict(x)          => x == t
          case Action.Store(x, _, _, _) => x == t
          case Action.Publish(x, _)     => x == t
          case Action.Complete(x)       => x == t
          case Action.Fail(x, _)        => x == t
        }
        val termIdx = tActions.indexWhere(a => terminalTargetOf(a).isDefined)
        assertEquals(
          termIdx,
          tActions.size - 1,
          s"trial $trial: target ${t.id} received actions after terminal action: $tActions"
        )
        if tActions.last == Action.Complete(t) then
          val published = tActions.collect { case Action.Publish(_, f) => f }
          assert(
            isWellFormedObject(published),
            s"trial $trial: target ${t.id} completed with malformed frame sequence: $published"
          )
          val totalBytes = published.map(_.byteSize.toLong).sum
          val hasError   = published.exists(_.isError)
          if totalBytes > maxBytes && !hasError then
            assert(
              tActions.contains(Action.Evict(t)),
              s"trial $trial: target ${t.id} exceeded maxBytes=$maxBytes ($totalBytes) without Evict"
            )
  }

  test("batch: uncorrelated multi-frame error after first target completes does not consume second target") {
    val t1 = targetFor(1)
    val t2 = targetFor(2)

    val events = List(
      Event.Frame(headerWithId(1)),
      Event.Frame(bodyEnd(Some(1))),
      Event.Frame(errorHeader),
      Event.Frame(errorBodyEnd(None)),
      Event.Frame(headerWithId(2)),
      Event.Frame(bodyEnd(Some(2))),
      Event.Eof
    )

    val (finalState, actions) = runAll(List(t1, t2), events)
    assertEquals(finalState, RouterState.Closed)
    val t2Published = actions.collect { case Action.Publish(t, f) if t == t2 => f }
    assert(t2Published.nonEmpty && !t2Published.exists(_.isError), s"expected t2 valid result, got $t2Published")
    assert(actions.contains(Action.Complete(t2)))
  }

  private enum WriterEvent:
    case Published(frame: ResponseFrame)
    case Evicted
    case Completed
    case Failed(err: Throwable)
    case Aborted

  private def recordingTarget(
      id: Int,
      subs: SignallingRef[IO, Int]
  ): IO[(Target, Ref[IO, List[WriterEvent]])] =
    for
      log    <- Ref.of[IO, List[WriterEvent]](Nil)
      closed <- Ref.of[IO, Boolean](false)
    yield
      def closeOnce(ev: WriterEvent): IO[Unit] =
        closed.getAndSet(true).flatMap(already => if already then IO.unit else log.update(_ :+ ev))
      val writer = new FlightWriter[ResponseFrame]:
        def publish(a: ResponseFrame): IO[Unit] = log.update(_ :+ WriterEvent.Published(a))
        def evict: IO[Unit]                     = log.update(_ :+ WriterEvent.Evicted)
        def complete: IO[Unit]                  = closeOnce(WriterEvent.Completed)
        def fail(err: Throwable): IO[Unit]      = closeOnce(WriterEvent.Failed(err))
        def abort: IO[Unit]                     = closeOnce(WriterEvent.Aborted)
        def subscribers: Stream[IO, Int]        = subs.discrete
      (Target(RequestID.Num(id), writer), log)

  test("an ID-first result over the routing limit streams at every input split") {
    val json  = s"""{"id":1,"result":"${"x" * 80}"}"""
    val bytes = json.getBytes(UTF_8)
    (0 to bytes.length).toList.traverse_ { at =>
      val input = Stream.chunk(Chunk.array(bytes.take(at))) ++ Stream.chunk(Chunk.array(bytes.drop(at)))
      for
        subs      <- SignallingRef[IO].of(1)
        (t1, log) <- recordingTarget(1, subs)
        (t2, _)   <- recordingTarget(2, subs)
        _         <- FlightRouter.route(
          NonEmptyList.of(t1, t2),
          ResponseStream.decode(input, Version.V2, None),
          32L,
          false,
          (_, _, _, _) => IO.unit,
          maxBufferBytes = 32L
        )
        events <- log.get
      yield
        assertEquals(events.last, WriterEvent.Completed, s"split at $at")
        assertEquals(events.collect { case WriterEvent.Published(f) => f.bytes.toList }.flatten, bytes.toList)
    }
  }

  test("route: store reuses a whole response array and detaches a batch member") {
    val bytes = bodyEnd(Some(1)).bytes.toArray
    val batch = s"[${new String(bytes, UTF_8)}]".getBytes(UTF_8)
    List(bytes, batch).traverse_ { input =>
      val response = ResponseStream.decode(Stream.chunk(Chunk.ArraySlice(input)), Version.V2, None)
      for
        subs        <- SignallingRef[IO].of(1)
        (target, _) <- recordingTarget(1, subs)
        stored      <- Deferred[IO, Array[Byte]]
        store: StoreFn = (_, payload, _, _) => stored.complete(payload).void
        _ <- FlightRouter.route(NonEmptyList.one(target), response, bytes.length.toLong, shouldStore = true, store)
        payload <- stored.tryGet.map(_.getOrElse(fail("expected a stored response")))
      yield
        assertEquals(payload.toList, bytes.toList)
        assertEquals(payload eq input, input eq bytes)
    }
  }

  test("route: publishes valid JSON frames, invokes store with valid JSON, and completes targets") {
    for
      subs      <- SignallingRef[IO].of(1)
      (t1, l1)  <- recordingTarget(1, subs)
      (t2, l2)  <- recordingTarget(2, subs)
      storedRef <- Ref.of[IO, List[(RequestID, Array[Byte])]](Nil)
      store: StoreFn = (id, bytes, _, _) => storedRef.update(_ :+ (id -> bytes))
      upstream       = Stream.emits(List(headerWithId(1), bodyEndForHeader(1), headerWithoutId, bodyEndFragment(2)))
      _ <- FlightRouter.route(
        NonEmptyList.of(t1, t2),
        TestStream(upstream),
        maxBytes = 4096L,
        shouldStore = true,
        store
      )
      e1     <- l1.get
      e2     <- l2.get
      stored <- storedRef.get
    yield
      assertEquals(e1.last, WriterEvent.Completed)
      assertEquals(e2.last, WriterEvent.Completed)
      val pub1 = e1.collect { case WriterEvent.Published(f) => f.bytes.toArray }.flatten.toArray
      val pub2 = e2.collect { case WriterEvent.Published(f) => f.bytes.toArray }.flatten.toArray
      assertValidJsonWithId(pub1, 1)
      assertValidJsonWithId(pub2, 2)
      assertEquals(stored.map(_._1), List(RequestID.Num(1), RequestID.Num(2)))
      assertValidJsonWithId(stored(0)._2, 1)
      assertValidJsonWithId(stored(1)._2, 2)
  }

  test("route: isolates Action.Store failures without failing the target") {
    for
      subs     <- SignallingRef[IO].of(1)
      (t1, l1) <- recordingTarget(1, subs)
      store: StoreFn = (_, _, _, _) => IO.raiseError(new RuntimeException("store boom"))
      upstream       = Stream.emits(List(headerWithId(1), bodyEndForHeader(1)))
      _  <- FlightRouter.route(NonEmptyList.one(t1), TestStream(upstream), maxBytes = 4096L, shouldStore = true, store)
      e1 <- l1.get
    yield
      assertEquals(e1.last, WriterEvent.Completed)
      assert(!e1.exists(_.isInstanceOf[WriterEvent.Failed]))
  }

  test("route: interrupts on allIdle and aborts remaining targets instead of failing as EOF") {
    for
      subs     <- SignallingRef[IO].of(1)
      (t1, l1) <- recordingTarget(1, subs)
      sent     <- Deferred[IO, Unit]
      upstream       = Stream.emit(headerWithId(1)) ++ Stream.eval(sent.complete(()) *> IO.never)
      store: StoreFn = (_, _, _, _) => IO.unit
      fib <- FlightRouter
        .route(NonEmptyList.one(t1), TestStream(upstream), maxBytes = 4096L, shouldStore = false, store)
        .start
      _  <- sent.get
      _  <- subs.set(0)
      _  <- fib.joinWithNever.timeout(2.seconds)
      e1 <- l1.get
    yield assertEquals(e1.last, WriterEvent.Aborted)
  }

  test("route: propagates upstream error as Fail to remaining targets") {
    val boom = new IOException("upstream reset")
    for
      subs     <- SignallingRef[IO].of(1)
      (t1, l1) <- recordingTarget(1, subs)
      upstream       = Stream.emit(headerWithId(1)) ++ Stream.raiseError[IO](boom)
      store: StoreFn = (_, _, _, _) => IO.unit
      res <- FlightRouter
        .route(NonEmptyList.one(t1), TestStream(upstream), maxBytes = 4096L, shouldStore = false, store)
        .attempt
      e1 <- l1.get
    yield
      assertEquals(res, Left(boom))
      assertEquals(e1.last, WriterEvent.Failed(boom))
  }

  test("route: external cancellation aborts remaining targets") {
    for
      subs     <- SignallingRef[IO].of(1)
      (t1, l1) <- recordingTarget(1, subs)
      sent     <- Deferred[IO, Unit]
      upstream       = Stream.emit(headerWithId(1)) ++ Stream.eval(sent.complete(()) *> IO.never)
      store: StoreFn = (_, _, _, _) => IO.unit
      fib <- FlightRouter
        .route(NonEmptyList.one(t1), TestStream(upstream), maxBytes = 4096L, shouldStore = false, store)
        .start
      _  <- sent.get
      _  <- fib.cancel.timeout(2.seconds)
      e1 <- l1.get
    yield assertEquals(e1.last, WriterEvent.Aborted)
  }

  test("route: cancellation during blocking store cancels cleanly and aborts target") {
    for
      subs     <- SignallingRef[IO].of(1)
      (t1, l1) <- recordingTarget(1, subs)
      inStore  <- Deferred[IO, Unit]
      store: StoreFn = (_, _, _, _) => inStore.complete(()) *> IO.never
      upstream       = Stream.emits(List(headerWithId(1), bodyEndForHeader(1)))
      fib <- FlightRouter
        .route(NonEmptyList.one(t1), TestStream(upstream), maxBytes = 4096L, shouldStore = true, store)
        .start
      _  <- inStore.get
      _  <- fib.cancel.timeout(2.seconds)
      e1 <- l1.get
    yield assertEquals(e1.last, WriterEvent.Aborted)
  }

  test("batch: unknown ID-last object after first target completes does not poison second target") {
    val t1 = targetFor(1)
    val t2 = targetFor(2)

    val events = List(
      Event.Frame(headerWithId(1)),
      Event.Frame(bodyEnd(Some(1))),
      Event.Frame(headerWithoutId),
      Event.Frame(bodyEnd(Some(99))),
      Event.Frame(headerWithId(2)),
      Event.Frame(bodyEnd(Some(2))),
      Event.Eof
    )

    val (finalState, actions) = runAll(List(t1, t2), events)
    assertEquals(finalState, RouterState.Closed)
    assert(actions.contains(Action.Complete(t2)), s"expected t2 to complete, got $actions")
    assert(!actions.exists { case Action.Fail(t, _) => t == t2; case _ => false })
  }

  test("batch: oversized buffered ID-last result and error drop buffer to Oversized and fail target at end") {
    val t1   = targetFor(1)
    val t2   = targetFor(2)
    val init = RouterState.initial(Map(t1.id -> t1, t2.id -> t2))

    val (afterHdr, _) = FlightRouter.transition(
      init,
      Event.Frame(headerWithoutId),
      maxBytes = 64L,
      shouldStore = false,
      maxBufferBytes = 64L
    )
    val (afterBig, _) = FlightRouter.transition(
      afterHdr,
      Event.Frame(body("x" * 100)),
      maxBytes = 64L,
      shouldStore = false,
      maxBufferBytes = 64L
    )
    afterBig match
      case RouterState.Active(ObjectPhase.Oversized, _, _, _) => ()
      case other                                              => fail(s"expected Oversized for result, got $other")
    val (_, endActs) = FlightRouter.transition(
      afterBig,
      Event.Frame(bodyEnd(Some(1))),
      maxBytes = 64L,
      shouldStore = false,
      maxBufferBytes = 64L
    )
    assert(endActs.exists { case Action.Fail(t, _) => t == t1; case _ => false })

    val (afterErrHdr, _) = FlightRouter.transition(
      init,
      Event.Frame(errorHeader),
      maxBytes = 64L,
      shouldStore = false,
      maxBufferBytes = 64L
    )
    val bigErrBody       = ResponseFrame.ErrorBody(Chunk.array(("e" * 100).getBytes(UTF_8)), errCtx)
    val (afterBigErr, _) = FlightRouter.transition(
      afterErrHdr,
      Event.Frame(bigErrBody),
      maxBytes = 64L,
      shouldStore = false,
      maxBufferBytes = 64L
    )
    afterBigErr match
      case RouterState.Active(ObjectPhase.Oversized, _, _, _) => ()
      case other                                              => fail(s"expected Oversized for error, got $other")
    val (_, errEndActs) = FlightRouter.transition(
      afterBigErr,
      Event.Frame(errorBodyEnd(Some(2))),
      maxBytes = 64L,
      shouldStore = false,
      maxBufferBytes = 64L
    )
    assert(errEndActs.exists { case Action.Fail(t, _) => t == t2; case _ => false })
  }

  test("maxBufferBytes exact boundaries for buffered result, error, and fallback error") {
    val t1   = targetFor(1)
    val t2   = targetFor(2)
    val init = RouterState.initial(Map(t1.id -> t1, t2.id -> t2))

    // Header exact boundary == maxBufferBytes stays BufferingResult; -1 goes Oversized
    val hLen       = headerWithoutId.byteSize.toLong
    val (hOk, _)   = FlightRouter.transition(init, Event.Frame(headerWithoutId), 1024L, true, maxBufferBytes = hLen)
    val (hOver, _) = FlightRouter.transition(init, Event.Frame(headerWithoutId), 1024L, true, maxBufferBytes = hLen - 1)
    assert(hOk.asInstanceOf[RouterState.Active].phase.isInstanceOf[ObjectPhase.BufferingResult])
    assertEquals(hOver.asInstanceOf[RouterState.Active].phase, ObjectPhase.Oversized)

    // ErrorHeader exact boundary == maxBufferBytes stays BufferingError; -1 goes Oversized
    val ehLen       = errorHeader.byteSize.toLong
    val (ehOk, _)   = FlightRouter.transition(init, Event.Frame(errorHeader), 1024L, true, maxBufferBytes = ehLen)
    val (ehOver, _) = FlightRouter.transition(init, Event.Frame(errorHeader), 1024L, true, maxBufferBytes = ehLen - 1)
    assert(ehOk.asInstanceOf[RouterState.Active].phase.isInstanceOf[ObjectPhase.BufferingError])
    assertEquals(ehOver.asInstanceOf[RouterState.Active].phase, ObjectPhase.Oversized)

    // BufferingResult + Body exact boundary
    val bFrame     = body("\"0x1\"")
    val hbLen      = hLen + bFrame.byteSize.toLong
    val (bOk, _)   = FlightRouter.transition(hOk, Event.Frame(bFrame), 1024L, true, maxBufferBytes = hbLen)
    val (bOver, _) = FlightRouter.transition(hOk, Event.Frame(bFrame), 1024L, true, maxBufferBytes = hbLen - 1)
    assert(bOk.asInstanceOf[RouterState.Active].phase.isInstanceOf[ObjectPhase.BufferingResult])
    assertEquals(bOver.asInstanceOf[RouterState.Active].phase, ObjectPhase.Oversized)

    // BufferingResult + BodyEnd exact boundary (== maxBufferBytes succeeds, -1 fails target)
    val end1        = bodyEndFragment(1)
    val resTotal    = hLen + end1.byteSize.toLong
    val (_, rEndOk) = FlightRouter.transition(
      hOk,
      Event.Frame(end1),
      maxBytes = resTotal,
      shouldStore = true,
      maxBufferBytes = resTotal
    )
    val (_, rEndNoSt) = FlightRouter.transition(
      hOk,
      Event.Frame(end1),
      maxBytes = resTotal,
      shouldStore = false,
      maxBufferBytes = resTotal
    )
    val (_, rEndEvict) = FlightRouter.transition(
      hOk,
      Event.Frame(end1),
      maxBytes = resTotal - 1,
      shouldStore = true,
      maxBufferBytes = resTotal
    )
    val (_, rEndOver) = FlightRouter.transition(
      hOk,
      Event.Frame(end1),
      maxBytes = resTotal,
      shouldStore = true,
      maxBufferBytes = resTotal - 1
    )
    assert(rEndOk.exists(_.isInstanceOf[Action.Store]))
    assert(rEndOk.contains(Action.Complete(t1)))
    assertValidJsonWithId(rEndOk.collect { case Action.Publish(_, f) => f.bytes.toArray }.flatten.toArray, 1)
    assert(!rEndNoSt.exists(_.isInstanceOf[Action.Store]))
    assert(!rEndNoSt.contains(Action.Evict(t1)))
    assert(rEndEvict.contains(Action.Evict(t1)))
    assert(!rEndEvict.exists(_.isInstanceOf[Action.Store]))
    assert(rEndOver.exists { case Action.Fail(t, _) => t == t1; case _ => false })

    // BufferingError + ErrorBody exact boundary
    val ebLen       = ehLen + errorBody.byteSize.toLong
    val (ebOk, _)   = FlightRouter.transition(ehOk, Event.Frame(errorBody), 1024L, true, maxBufferBytes = ebLen)
    val (ebOver, _) = FlightRouter.transition(ehOk, Event.Frame(errorBody), 1024L, true, maxBufferBytes = ebLen - 1)
    assert(ebOk.asInstanceOf[RouterState.Active].phase.isInstanceOf[ObjectPhase.BufferingError])
    assertEquals(ebOver.asInstanceOf[RouterState.Active].phase, ObjectPhase.Oversized)

    // BufferingError + ErrorBodyEnd exact boundary
    val errEnd2       = errorBodyEndFragment(Some(2))
    val errTotal      = ehLen + errEnd2.byteSize.toLong
    val (_, eEndOk)   = FlightRouter.transition(ehOk, Event.Frame(errEnd2), 1024L, true, maxBufferBytes = errTotal)
    val (_, eEndOver) = FlightRouter.transition(ehOk, Event.Frame(errEnd2), 1024L, true, maxBufferBytes = errTotal - 1)
    assert(eEndOk.contains(Action.Complete(t2)))
    assertValidJsonWithId(eEndOk.collect { case Action.Publish(_, f) => f.bytes.toArray }.flatten.toArray, 2)
    assert(eEndOver.exists { case Action.Fail(t, _) => t == t2; case _ => false })

    // Idle + ErrorBodyEnd(None) fallback exact boundary
    val fbErr       = errorBodyEnd(None)
    val fbLen       = fbErr.byteSize.toLong
    val (fbOk, _)   = FlightRouter.transition(init, Event.Frame(fbErr), 1024L, true, maxBufferBytes = fbLen)
    val (fbOver, _) = FlightRouter.transition(init, Event.Frame(fbErr), 1024L, true, maxBufferBytes = fbLen - 1)
    assert(fbOk.asInstanceOf[RouterState.Active].eofFallback.isInstanceOf[EofFallback.UncorrelatedError])
    assertEquals(fbOver.asInstanceOf[RouterState.Active].eofFallback, EofFallback.Truncated)
  }

  test("streaming maxBytes exact boundaries for Header, Body, BodyEnd, and shouldStore=false") {
    val t1   = targetFor(1)
    val init = RouterState.initial(Map(t1.id -> t1))
    val h    = headerWithId(1)
    val b    = body("\"0x1\"")
    val e    = bodyEnd(None)
    val hLen = h.byteSize.toLong
    val bLen = hLen + b.byteSize.toLong
    val tot  = bLen + e.byteSize.toLong

    // Exact == maxBytes stores at BodyEnd without evicting
    val (s1, a1) = FlightRouter.transition(init, Event.Frame(h), maxBytes = tot, shouldStore = true)
    val (s2, a2) = FlightRouter.transition(s1, Event.Frame(b), maxBytes = tot, shouldStore = true)
    val (_, a3)  = FlightRouter.transition(s2, Event.Frame(e), maxBytes = tot, shouldStore = true)
    assert(!a1.contains(Action.Evict(t1)))
    assert(!a2.contains(Action.Evict(t1)))
    assert(a3.exists(_.isInstanceOf[Action.Store]))
    assert(a3.contains(Action.Complete(t1)))

    // Header > maxBytes evicts immediately; Body > maxBytes evicts on Body
    val (_, hEvict) = FlightRouter.transition(init, Event.Frame(h), maxBytes = hLen - 1, shouldStore = true)
    assert(hEvict.contains(Action.Evict(t1)))
    val (sb1, _)    = FlightRouter.transition(init, Event.Frame(h), maxBytes = bLen - 1, shouldStore = true)
    val (_, bEvict) = FlightRouter.transition(sb1, Event.Frame(b), maxBytes = bLen - 1, shouldStore = true)
    assert(bEvict.contains(Action.Evict(t1)))

    // shouldStore = false never stores even when total <= maxBytes
    val (n1, _) = FlightRouter.transition(init, Event.Frame(h), maxBytes = tot, shouldStore = false)
    val (n2, _) = FlightRouter.transition(n1, Event.Frame(b), maxBytes = tot, shouldStore = false)
    val (_, n3) = FlightRouter.transition(n2, Event.Frame(e), maxBytes = tot, shouldStore = false)
    assert(!n3.exists(_.isInstanceOf[Action.Store]))
    assert(n3.contains(Action.Complete(t1)))
  }

  test("singleTarget streams ErrorHeader+ErrorBodyEnd(None) while multi-target keeps buffering even with 1 remaining") {
    // Single target: ErrorHeader + ErrorBodyEnd(None) streams directly and completes
    val t1       = targetFor(1)
    val single   = RouterState.initial(Map(t1.id -> t1))
    val (s1, a1) = FlightRouter.transition(single, Event.Frame(errorHeader), 1024L, shouldStore = true)
    assertEquals(s1.asInstanceOf[RouterState.Active].phase, ObjectPhase.StreamingError(t1))
    assert(a1.contains(Action.Evict(t1)))
    val (_, a2) = FlightRouter.transition(s1, Event.Frame(errorBodyEndFragment(None)), 1024L, shouldStore = true)
    assert(a2.contains(Action.Complete(t1)))
    val assembledErr = (a1 ++ a2).collect { case Action.Publish(_, f) => f.bytes.toArray }.flatten.toArray
    assert(parse(new String(assembledErr, UTF_8)).exists(_.isObject))

    // Multi-target: after target 1 finishes (1 remaining), Header(None) must STILL buffer, not stream
    val t2      = targetFor(2)
    val multi   = RouterState.initial(Map(t1.id -> t1, t2.id -> t2))
    val (m1, _) = FlightRouter.transition(multi, Event.Frame(bodyEnd(Some(1))), 1024L, shouldStore = true)
    val (m2, a) = FlightRouter.transition(m1, Event.Frame(headerWithoutId), 1024L, shouldStore = true)
    assert(m2.asInstanceOf[RouterState.Active].phase.isInstanceOf[ObjectPhase.BufferingResult])
    assertEquals(a, Nil)
  }

  test("scan emits EOF abort actions and route waits until ALL targets reach 0 subscribers before interrupting") {
    val t1         = targetFor(1)
    val eofActions = Stream.empty
      .through(FlightRouter.scan(Map(t1.id -> t1), maxBytes = 1024L, shouldStore = false))
      .compile
      .toList

    for
      acts <- eofActions
      _    <- IO(assert(acts.flatten.exists { case Action.Fail(t, _) => t == t1; case _ => false }))
      // Multi-target allIdle: target 1 drops to 0, target 2 stays at 1 -> upstream must NOT be interrupted yet
      sub1    <- SignallingRef[IO, Int](1)
      sub2    <- SignallingRef[IO, Int](1)
      gate    <- Deferred[IO, Unit]
      aborted <- Ref.of[IO, Int](0)
      mkWriter = (sig: SignallingRef[IO, Int]) =>
        new FlightWriter[ResponseFrame]:
          def publish(a: ResponseFrame): IO[Unit] = IO.unit
          def evict: IO[Unit]                     = IO.unit
          def complete: IO[Unit]                  = IO.unit
          def fail(err: Throwable): IO[Unit]      = IO.unit
          def abort: IO[Unit]                     = aborted.update(_ + 1)
          def subscribers: Stream[IO, Int]        = sig.discrete
      w1       = Target(RequestID.Num(1), mkWriter(sub1))
      w2       = Target(RequestID.Num(2), mkWriter(sub2))
      upstream = Stream.exec(gate.complete(()) *> IO.never)
      fib <- FlightRouter
        .route(
          NonEmptyList.of(w1, w2),
          TestStream(upstream),
          maxBytes = 1024L,
          shouldStore = false,
          store = (_, _, _, _) => IO.unit
        )
        .start
      _ <- gate.get.timeout(2.seconds)
      _ <- sub1.set(0)
      _ <- IO.sleep(100.millis)
      // Must still be running because sub2 is still 1
      stillRunning <- fib.join.timeoutTo(50.millis, IO.pure(null))
      _            <- IO(assertEquals(stillRunning, null))
      // Now drop sub2 to 0 -> must interrupt and abort both targets
      _        <- sub2.set(0)
      _        <- fib.joinWithNever.timeout(2.seconds)
      nAborted <- aborted.get
    yield assert(nAborted >= 2)
  }
