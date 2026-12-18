// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.cache

import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import fs2.Chunk
import fs2.Stream
import fs2.concurrent.SignallingRef
import java.io.IOException
import java.nio.charset.StandardCharsets.UTF_8
import lobster.*
import lobster.cache.FlightRouter.*
import lobster.core.Singleflight.FlightWriter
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
    ResponseFrame.Header(Chunk.array(bytes), Some(Fixtures.idContextOf(bytes, RequestID.Num(id))))

  private def headerWithInvalidBounds(id: Int): ResponseFrame.Header =
    val str = s"""{"jsonrpc":"2.0","id":$id,"result":"""
    ResponseFrame.Header(Chunk.array(str.getBytes(UTF_8)), Some(IDContext(RequestID.Num(id), 0, str.length + 50)))

  private val headerWithoutId: ResponseFrame.Header =
    ResponseFrame.Header(Chunk.array("""{"jsonrpc":"2.0","result":""".getBytes(UTF_8)), None)

  private def body(s: String = "\"0x1\""): ResponseFrame.Body =
    ResponseFrame.Body(Chunk.array(s.getBytes(UTF_8)))

  private def bodyEnd(id: Option[Int]): ResponseFrame.BodyEnd =
    val bytes = id match
      case Some(n) => s"""{"jsonrpc":"2.0","id":$n,"result":"0x1"}""".getBytes(UTF_8)
      case None    => """"0x1"}""".getBytes(UTF_8)
    val ctx = id.map(n => Fixtures.idContextOf(bytes, RequestID.Num(n)))
    ResponseFrame.BodyEnd(Chunk.array(bytes), ctx, None)

  private val errCtx = ErrorContext(ErrorSource.Node, Some(-32700), Some("parse error"))

  private val errorHeader: ResponseFrame.ErrorHeader =
    ResponseFrame.ErrorHeader(Chunk.array("""{"jsonrpc":"2.0","error":{""".getBytes(UTF_8)), errCtx)

  private val errorBody: ResponseFrame.ErrorBody =
    ResponseFrame.ErrorBody(Chunk.array(""""code":-32700,"message":"parse"}""".getBytes(UTF_8)), errCtx)

  private def errorBodyEnd(id: Option[Int]): ResponseFrame.ErrorBodyEnd =
    val bytes = id match
      case Some(n) => s"""{"jsonrpc":"2.0","id":$n,"error":{"code":-32000,"message":"boom"}}""".getBytes(UTF_8)
      case None    => """{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}""".getBytes(UTF_8)
    val ctx = id.map(n => Fixtures.idContextOf(bytes, RequestID.Num(n)))
    ResponseFrame.ErrorBodyEnd(Chunk.array(bytes), ctx, errCtx)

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
          case ResponseFrame.Header(_, id)          => id.map(_.value)
          case ResponseFrame.BodyEnd(_, id, _)      => id.map(_.value)
          case ResponseFrame.ErrorBodyEnd(_, id, _) => id.map(_.value)
          case _                                    => None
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

  test("route: publishes frames, invokes store, and completes targets") {
    for
      subs      <- SignallingRef[IO].of(1)
      (t1, l1)  <- recordingTarget(1, subs)
      (t2, l2)  <- recordingTarget(2, subs)
      storedRef <- Ref.of[IO, List[RequestID]](Nil)
      store: StoreFn = (id, _, _, _) => storedRef.update(_ :+ id)
      upstream       = Stream.emits(List(headerWithId(1), bodyEnd(Some(1)), headerWithId(2), bodyEnd(Some(2))))
      _      <- FlightRouter.route(NonEmptyList.of(t1, t2), upstream, maxBytes = 4096L, shouldStore = true, store)
      e1     <- l1.get
      e2     <- l2.get
      stored <- storedRef.get
    yield
      assertEquals(e1.last, WriterEvent.Completed)
      assertEquals(e2.last, WriterEvent.Completed)
      assertEquals(stored, List(RequestID.Num(1), RequestID.Num(2)))
  }

  test("route: isolates Action.Store failures without failing the target") {
    for
      subs     <- SignallingRef[IO].of(1)
      (t1, l1) <- recordingTarget(1, subs)
      store: StoreFn = (_, _, _, _) => IO.raiseError(new RuntimeException("store boom"))
      upstream       = Stream.emits(List(headerWithId(1), bodyEnd(Some(1))))
      _  <- FlightRouter.route(NonEmptyList.one(t1), upstream, maxBytes = 4096L, shouldStore = true, store)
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
      fib <- FlightRouter.route(NonEmptyList.one(t1), upstream, maxBytes = 4096L, shouldStore = false, store).start
      _   <- sent.get
      _   <- subs.set(0)
      _   <- fib.joinWithNever.timeout(2.seconds)
      e1  <- l1.get
    yield assertEquals(e1.last, WriterEvent.Aborted)
  }

  test("route: propagates upstream error as Fail to remaining targets") {
    val boom = new IOException("upstream reset")
    for
      subs     <- SignallingRef[IO].of(1)
      (t1, l1) <- recordingTarget(1, subs)
      upstream       = Stream.emit(headerWithId(1)) ++ Stream.raiseError[IO](boom)
      store: StoreFn = (_, _, _, _) => IO.unit
      res <- FlightRouter.route(NonEmptyList.one(t1), upstream, maxBytes = 4096L, shouldStore = false, store).attempt
      e1  <- l1.get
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
      fib <- FlightRouter.route(NonEmptyList.one(t1), upstream, maxBytes = 4096L, shouldStore = false, store).start
      _   <- sent.get
      _   <- fib.cancel.timeout(2.seconds)
      e1  <- l1.get
    yield assertEquals(e1.last, WriterEvent.Aborted)
  }

  test("route: cancellation during blocking store cancels cleanly and aborts target") {
    for
      subs     <- SignallingRef[IO].of(1)
      (t1, l1) <- recordingTarget(1, subs)
      inStore  <- Deferred[IO, Unit]
      store: StoreFn = (_, _, _, _) => inStore.complete(()) *> IO.never
      upstream       = Stream.emits(List(headerWithId(1), bodyEnd(Some(1))))
      fib <- FlightRouter.route(NonEmptyList.one(t1), upstream, maxBytes = 4096L, shouldStore = true, store).start
      _   <- inStore.get
      _   <- fib.cancel.timeout(2.seconds)
      e1  <- l1.get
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
