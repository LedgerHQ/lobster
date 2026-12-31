// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package response

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import java.io.IOException
import lobster.core.ReplayTopic
import lobster.core.Singleflight
import lobster.core.Singleflight.FlightWriter
import lobster.core.Singleflight.Result

/**
 * Each subscriber receives an opaque response with its own request ID.
 */
final class FlightRouter[K] private (
    flights: Singleflight[K, RequestID, FlightRouter.Item],
    bufferLimit: ResponseBufferLimit
):
  def run(
      requests: List[Singleflight.Request[K, RequestID]],
      duplicates: Map[K, List[RequestID]] = Map.empty[K, List[RequestID]]
  )(
      produce: NonEmptyList[FlightRouter.Target] => IO[Unit]
  ): Resource[IO, List[Result[RequestID, ResponseStream]]] =
    flights
      .run(requests) { jobs =>
        val targets = jobs.map(job => FlightRouter.Target(job.meta, job.writer))
        IO.defer(produce(targets)).handleErrorWith(err => jobs.traverse_(_.writer.fail(err).attempt.void))
      }
      .map { results =>
        results.zip(requests).map {
          case (Result.Fill(s), req) =>
            Result.Fill(subscribe(s, req.meta, req.meta, duplicates.getOrElse(req.key, Nil)))
          case (Result.Joined(expected, s), req) =>
            Result.Joined(expected, subscribe(s, expected, req.meta, duplicates.getOrElse(req.key, Nil)))
          case (Result.Bypass, _) => Result.Bypass
        }
      }

  // All subscribers share the ID-free hit and replay it with their own IDs.
  private def subscribe(
      items: Stream[IO, FlightRouter.Item],
      expected: RequestID,
      id: RequestID,
      duplicates: List[RequestID]
  ): ResponseStream =
    ResponseStream.wrap(items.pull.uncons1.flatMap {
      case Some((hit: ResponseStream.Stored, _)) =>
        ResponseStream.raw(ResponseStream.concat((id :: duplicates).map(hit.replay))).pull.echo
      case Some((first: ResponseFrame, tail)) =>
        val frames = Stream.emit(first) ++ tail.collect { case frame: ResponseFrame => frame }
        val live   = if expected == id then frames else frames.through(rewriteId[IO](expected, id, bufferLimit))
        ResponseStream.raw(replayDuplicates(ResponseStream.wrap(live), id, duplicates)).pull.echo
      case None => Pull.done
    }.stream)

  def replayDuplicates(stream: ResponseStream, id: RequestID, duplicates: List[RequestID]): ResponseStream =
    stream.replayForDuplicates(id, duplicates, bufferLimit) {
      val error = JrpcErrors.internalError(s"batch replay exceeded maxResponseBufferBytes=${bufferLimit.bytes}")
      ResponseStream.errors(duplicates, error)
    }

/**
 * Total, pure Mealy state machine and fs2 [[Pipe]] scanner that demultiplexes an upstream
 * [[ResponseFrame]] stream into one or more [[FlightWriter]] targets (single or batched), bounded
 * by `maxBytes` for both cache storage and flight eviction.
 *
 * Every stream event ([[Event.Frame]], [[Event.Eof]], [[Event.UpstreamError]]) is handled
 * exhaustively by [[transition]]; interruption/cancellation cleanup is guaranteed by [[route]].
 */
object FlightRouter:

  private[response] type Item = ResponseFrame | ResponseStream.Stored

  def resource[K](bufferLimit: ResponseBufferLimit): Resource[IO, FlightRouter[K]] =
    Singleflight
      .resource[K, RequestID, Item](ReplayTopic.create[Item])
      .map(new FlightRouter(_, bufferLimit))

  final class Target private[response] (val id: RequestID, private[response] val writer: FlightWriter[Item]):
    def complete(response: ResponseStream.Stored): IO[Unit] = writer.publish(response) *> writer.complete

  /**
   * Per-target byte/cache tracking while streaming a non-error result object.
   */
  private[response] enum StreamAcc:
    case Accumulating(frames: Vector[ResponseFrame], bytes: Long)
    case Counting(bytes: Long)
    case Evicted

  private[response] object StreamAcc:
    def initial(shouldStore: Boolean): StreamAcc =
      if shouldStore then Accumulating(Vector.empty, 0L) else Counting(0L)

  /**
   * Current JSON object framing phase inside [[RouterState.Active]].
   */
  private[response] enum ObjectPhase:
    case Idle
    case StreamingResult(target: Target, acc: StreamAcc)
    case StreamingError(target: Target)
    case BufferingResult(frames: Vector[ResponseFrame], bytes: Long)
    case BufferingError(frames: Vector[ResponseFrame], bytes: Long)
    case Oversized
    case Skipping

  /**
   * What unanswered targets receive at [[Event.Eof]].
   */
  private[response] enum EofFallback:
    case Truncated
    case UncorrelatedError(frames: NonEmptyList[ResponseFrame])

  /**
   * Top-level router state: either actively routing or permanently [[Closed]] (absorbing sink).
   */
  private[response] enum RouterState:
    case Active(
        phase: ObjectPhase,
        remaining: Map[RequestID, Target],
        eofFallback: EofFallback,
        singleTarget: Boolean
    )
    case Closed

  private[response] object RouterState:
    def initial(targets: Map[RequestID, Target]): RouterState =
      Active(ObjectPhase.Idle, targets, EofFallback.Truncated, singleTarget = targets.size == 1)

  /**
   * Closed input alphabet for [[transition]].
   */
  private[response] enum Event:
    case Frame(frame: ResponseFrame)
    case Eof
    case UpstreamError(err: Throwable)

  /**
   * Closed output alphabet emitted by [[transition]] and executed by [[runActions]].
   */
  private[response] enum Action:
    case Evict(target: Target)
    case Store(target: Target, frames: Vector[ResponseFrame], totalBytes: Long, end: ResponseFrame.BodyEnd)
    case Publish(target: Target, frame: ResponseFrame)
    case Complete(target: Target)
    case Fail(target: Target, err: Throwable)

  type StoreFn = ResponseStream.Collected => IO[Unit]

  private def stepResultAcc(
      t: Target,
      acc: StreamAcc,
      frame: ResponseFrame,
      maxBytes: Long,
      shouldStore: Boolean,
      isEnd: Boolean
  ): (StreamAcc, List[Action]) =
    val (nextAcc, preActions) = acc match
      case StreamAcc.Accumulating(frames, bytes) =>
        val nextBytes = bytes + frame.byteSize
        if nextBytes > maxBytes then (StreamAcc.Evicted, List(Action.Evict(t)))
        else
          val nextFrames  = frames :+ frame
          val storeAction = frame match
            case end: ResponseFrame.BodyEnd if shouldStore =>
              List(Action.Store(t, nextFrames, nextBytes, end))
            case _ => Nil
          (StreamAcc.Accumulating(nextFrames, nextBytes), storeAction)

      case StreamAcc.Counting(bytes) =>
        val nextBytes = bytes + frame.byteSize
        if nextBytes > maxBytes then (StreamAcc.Evicted, List(Action.Evict(t)))
        else (StreamAcc.Counting(nextBytes), Nil)

      case StreamAcc.Evicted =>
        (StreamAcc.Evicted, Nil)

    val completeAction = if isEnd then List(Action.Complete(t)) else Nil
    (nextAcc, preActions ++ List(Action.Publish(t, frame)) ++ completeAction)

  /**
   * Total transition function `(RouterState, Event) => (RouterState, List[Action])`.
   * Every `(ObjectPhase, ResponseFrame)` cell and every terminal event is explicitly decided.
   */
  private[response] def transition(
      state: RouterState,
      event: Event,
      maxBytes: Long,
      shouldStore: Boolean,
      maxBufferBytes: Long = ResponseBufferLimit.default.bytes
  ): (RouterState, List[Action]) =
    state match
      case RouterState.Closed         => (RouterState.Closed, Nil)
      case active: RouterState.Active =>
        event match
          case Event.Eof =>
            val midObjectTarget: Option[Target] = active.phase match
              case ObjectPhase.StreamingResult(t, _) => Some(t)
              case ObjectPhase.StreamingError(t)     => Some(t)
              case ObjectPhase.Idle | ObjectPhase.BufferingResult(_, _) | ObjectPhase.BufferingError(_, _) |
                  ObjectPhase.Oversized | ObjectPhase.Skipping =>
                None

            val midActions =
              midObjectTarget.toList.map(t => Action.Fail(t, new IOException("upstream stream ended mid-object")))
            val restTargets = midObjectTarget match
              case Some(t) => active.remaining - t.id
              case None    => active.remaining

            val restActions = restTargets.values.toList.flatMap { t =>
              active.eofFallback match
                case EofFallback.UncorrelatedError(errFrames) =>
                  (Action.Evict(t) :: errFrames.toList.map(Action.Publish(t, _))) :+ Action.Complete(t)
                case EofFallback.Truncated =>
                  List(Action.Fail(t, new IOException("upstream stream ended without BodyEnd")))
            }
            (RouterState.Closed, midActions ++ restActions)

          case Event.UpstreamError(err) =>
            (RouterState.Closed, active.remaining.values.toList.map(Action.Fail(_, err)))

          case Event.Frame(frame) =>
            stepFrame(active, frame, maxBytes, shouldStore, maxBufferBytes)

  private def stepFrame(
      st: RouterState.Active,
      frame: ResponseFrame,
      maxBytes: Long,
      shouldStore: Boolean,
      maxBufferBytes: Long
  ): (RouterState.Active, List[Action]) =
    import ObjectPhase.*

    def soleTarget(rem: Map[RequestID, Target]): Option[Target] =
      if rem.size == 1 then Some(rem.values.head) else None

    def resolve(rem: Map[RequestID, Target], id: IDContext.Final): Option[Target] =
      id match
        case ctx: IDContext.Found => rem.get(ctx.value)
        case IDContext.Absent     => if st.singleTarget then soleTarget(rem) else None

    def recordFallbackError(frames: NonEmptyList[ResponseFrame]): EofFallback =
      st.eofFallback match
        case EofFallback.Truncated                   => EofFallback.UncorrelatedError(frames)
        case existing: EofFallback.UncorrelatedError => existing

    def failStreaming(t: Target, reason: String): (RouterState.Active, List[Action]) =
      (st.copy(phase = Idle, remaining = st.remaining - t.id), List(Action.Fail(t, new IOException(reason))))

    def startHeader(base: RouterState.Active, h: ResponseFrame.Header): (RouterState.Active, List[Action]) =
      h.id match
        case ctx: IDContext.Found =>
          base.remaining.get(ctx.value) match
            case Some(t) =>
              val (acc, actions) =
                stepResultAcc(t, StreamAcc.initial(shouldStore), h, maxBytes, shouldStore, isEnd = false)
              (base.copy(phase = StreamingResult(t, acc)), actions)
            case None =>
              (base.copy(phase = Skipping), Nil)
        case IDContext.Absent | IDContext.Pending =>
          if base.singleTarget then
            soleTarget(base.remaining) match
              case Some(t) =>
                val (acc, actions) =
                  stepResultAcc(t, StreamAcc.initial(shouldStore), h, maxBytes, shouldStore, isEnd = false)
                (base.copy(phase = StreamingResult(t, acc)), actions)
              case None =>
                (base.copy(phase = Skipping), Nil)
          else if h.byteSize > maxBufferBytes then (base.copy(phase = Oversized), Nil)
          else (base.copy(phase = BufferingResult(Vector(h), h.byteSize.toLong)), Nil)

    def startErrorHeader(base: RouterState.Active, eh: ResponseFrame.ErrorHeader): (RouterState.Active, List[Action]) =
      if base.singleTarget then
        soleTarget(base.remaining) match
          case Some(t) =>
            (base.copy(phase = StreamingError(t)), List(Action.Evict(t), Action.Publish(t, eh)))
          case None =>
            (base.copy(phase = Skipping), Nil)
      else if eh.byteSize > maxBufferBytes then (base.copy(phase = Oversized), Nil)
      else (base.copy(phase = BufferingError(Vector(eh), eh.byteSize.toLong)), Nil)

    def finishBufferedResult(
        t: Target,
        frames: Vector[ResponseFrame],
        total: Long,
        end: ResponseFrame.BodyEnd
    ): (RouterState.Active, List[Action]) =
      val pre =
        if total > maxBytes then List(Action.Evict(t))
        else if shouldStore then List(Action.Store(t, frames, total, end))
        else Nil
      val actions = pre ++ frames.map(Action.Publish(t, _)) :+ Action.Complete(t)
      (st.copy(phase = Idle, remaining = st.remaining - t.id), actions)

    def finishBufferedError(
        t: Target,
        frames: Vector[ResponseFrame]
    ): (RouterState.Active, List[Action]) =
      val actions = (Action.Evict(t) :: frames.map(Action.Publish(t, _)).toList) :+ Action.Complete(t)
      (st.copy(phase = Idle, remaining = st.remaining - t.id), actions)

    def begin(start: RouterState.Active => (RouterState.Active, List[Action])) =
      val (base, aborted) = st.phase match
        case StreamingResult(t, _) =>
          failStreaming(t, "upstream started new object before BodyEnd")
        case StreamingError(t) =>
          failStreaming(t, "upstream started new object before ErrorBodyEnd")
        case _ => (st, Nil)
      val (next, actions) = start(base)
      (next, aborted ++ actions)

    (st.phase, frame) match
      case (_, h: ResponseFrame.Header)      => begin(startHeader(_, h))
      case (_, h: ResponseFrame.ErrorHeader) => begin(startErrorHeader(_, h))

      // --- Idle ---
      case (Idle, _: ResponseFrame.Body | _: ResponseFrame.ErrorBody) =>
        (st, Nil)
      case (Idle, e: ResponseFrame.BodyEnd) =>
        resolve(st.remaining, e.id) match
          case Some(t) =>
            val (_, actions) = stepResultAcc(t, StreamAcc.initial(shouldStore), e, maxBytes, shouldStore, isEnd = true)
            (st.copy(phase = Idle, remaining = st.remaining - t.id), actions)
          case None => (st, Nil)
      case (Idle, errEnd: ResponseFrame.ErrorBodyEnd) =>
        errEnd.id match
          case ctx: IDContext.Found =>
            st.remaining.get(ctx.value) match
              case Some(t) =>
                (
                  st.copy(phase = Idle, remaining = st.remaining - t.id),
                  List(Action.Evict(t), Action.Publish(t, errEnd), Action.Complete(t))
                )
              case None => (st, Nil)
          case IDContext.Absent =>
            if errEnd.byteSize <= maxBufferBytes then
              (st.copy(phase = Idle, eofFallback = recordFallbackError(NonEmptyList.one(errEnd))), Nil)
            else (st.copy(phase = Idle), Nil)

      // --- StreamingResult(t, acc) ---
      case (StreamingResult(t, acc), b: ResponseFrame.Body) =>
        val (nextAcc, actions) = stepResultAcc(t, acc, b, maxBytes, shouldStore, isEnd = false)
        (st.copy(phase = StreamingResult(t, nextAcc)), actions)
      case (StreamingResult(t, acc), e: ResponseFrame.BodyEnd) =>
        val matchesTarget = e.id match
          case ctx: IDContext.Found => ctx.value == t.id
          case IDContext.Absent     => true
        if matchesTarget then
          val (_, actions) = stepResultAcc(t, acc, e, maxBytes, shouldStore, isEnd = true)
          (st.copy(phase = Idle, remaining = st.remaining - t.id), actions)
        else failStreaming(t, "upstream BodyEnd id mismatched active target")
      case (StreamingResult(t, _), _: ResponseFrame.ErrorBody | _: ResponseFrame.ErrorBodyEnd) =>
        failStreaming(t, "upstream emitted error frame inside result object")

      // --- StreamingError(t) ---
      case (StreamingError(t), eb: ResponseFrame.ErrorBody) =>
        (st, List(Action.Publish(t, eb)))
      case (StreamingError(t), errEnd: ResponseFrame.ErrorBodyEnd) =>
        val matchesTarget = errEnd.id match
          case ctx: IDContext.Found => ctx.value == t.id
          case IDContext.Absent     => true
        if matchesTarget then
          (
            st.copy(phase = Idle, remaining = st.remaining - t.id),
            List(Action.Publish(t, errEnd), Action.Complete(t))
          )
        else failStreaming(t, "upstream ErrorBodyEnd id mismatched active target")
      case (StreamingError(t), _: ResponseFrame.Body | _: ResponseFrame.BodyEnd) =>
        failStreaming(t, "upstream emitted result frame inside error object")

      // --- BufferingResult(frames, bytes) ---
      case (BufferingResult(frames, bytes), b: ResponseFrame.Body) =>
        val nextBytes = bytes + b.byteSize
        if nextBytes > maxBufferBytes then (st.copy(phase = Oversized), Nil)
        else (st.copy(phase = BufferingResult(frames :+ b, nextBytes)), Nil)
      case (BufferingResult(frames, bytes), e: ResponseFrame.BodyEnd) =>
        val total = bytes + e.byteSize
        if total > maxBufferBytes then
          resolve(st.remaining, e.id) match
            case Some(t) =>
              (
                st.copy(phase = Idle, remaining = st.remaining - t.id),
                List(
                  Action.Fail(t, new IOException(s"buffered batch response exceeded maxBufferBytes=$maxBufferBytes"))
                )
              )
            case None => (st.copy(phase = Idle), Nil)
        else
          resolve(st.remaining, e.id) match
            case Some(t) => finishBufferedResult(t, frames :+ e, total, e)
            case None    => (st.copy(phase = Idle), Nil)
      case (BufferingResult(_, _), _: ResponseFrame.ErrorBody | _: ResponseFrame.ErrorBodyEnd) =>
        (st.copy(phase = Idle), Nil)

      // --- BufferingError(frames, bytes) ---
      case (BufferingError(frames, bytes), eb: ResponseFrame.ErrorBody) =>
        val nextBytes = bytes + eb.byteSize
        if nextBytes > maxBufferBytes then (st.copy(phase = Oversized), Nil)
        else (st.copy(phase = BufferingError(frames :+ eb, nextBytes)), Nil)
      case (BufferingError(frames, bytes), errEnd: ResponseFrame.ErrorBodyEnd) =>
        if bytes + errEnd.byteSize > maxBufferBytes then
          errEnd.id match
            case ctx: IDContext.Found =>
              st.remaining.get(ctx.value) match
                case Some(t) =>
                  (
                    st.copy(phase = Idle, remaining = st.remaining - t.id),
                    List(
                      Action.Fail(t, new IOException(s"buffered batch error exceeded maxBufferBytes=$maxBufferBytes"))
                    )
                  )
                case None => (st.copy(phase = Idle), Nil)
            case IDContext.Absent => (st.copy(phase = Idle), Nil)
        else
          errEnd.id match
            case ctx: IDContext.Found =>
              st.remaining.get(ctx.value) match
                case Some(t) => finishBufferedError(t, frames :+ errEnd)
                case None    => (st.copy(phase = Idle), Nil)
            case IDContext.Absent =>
              val errFrames = NonEmptyList.fromList(frames.toList) match
                case Some(nel) => nel.append(errEnd)
                case None      => NonEmptyList.one(errEnd)
              (st.copy(phase = Idle, eofFallback = recordFallbackError(errFrames)), Nil)
      case (BufferingError(_, _), _: ResponseFrame.Body | _: ResponseFrame.BodyEnd) =>
        (st.copy(phase = Idle), Nil)

      // --- Oversized (buffered unknown-ID object exceeded maxBufferBytes) ---
      case (Oversized, _: ResponseFrame.Body | _: ResponseFrame.ErrorBody) =>
        (st, Nil)
      case (Oversized, e: ResponseFrame.BodyEnd) =>
        resolve(st.remaining, e.id) match
          case Some(t) =>
            (
              st.copy(phase = Idle, remaining = st.remaining - t.id),
              List(Action.Fail(t, new IOException(s"buffered batch response exceeded maxBufferBytes=$maxBufferBytes")))
            )
          case None => (st.copy(phase = Idle), Nil)
      case (Oversized, errEnd: ResponseFrame.ErrorBodyEnd) =>
        errEnd.id match
          case ctx: IDContext.Found =>
            st.remaining.get(ctx.value) match
              case Some(t) =>
                (
                  st.copy(phase = Idle, remaining = st.remaining - t.id),
                  List(Action.Fail(t, new IOException(s"buffered batch error exceeded maxBufferBytes=$maxBufferBytes")))
                )
              case None => (st.copy(phase = Idle), Nil)
          case IDContext.Absent => (st.copy(phase = Idle), Nil)

      // --- Skipping ---
      case (Skipping, _: ResponseFrame.Body | _: ResponseFrame.ErrorBody) =>
        (st, Nil)
      case (Skipping, _: ResponseFrame.BodyEnd | _: ResponseFrame.ErrorBodyEnd) =>
        (st.copy(phase = Idle), Nil)

  private def runActions(actions: List[Action], store: StoreFn): IO[Unit] =
    actions.traverse_ {
      case Action.Evict(t)                   => t.writer.evict
      case Action.Store(t, frames, bytes, e) =>
        e.validId(bytes, t.id).traverse_ { ctx =>
          store(new ResponseStream.Collected(frames, ctx)).attempt.void
        }
      case Action.Publish(t, frame) => t.writer.publish(frame)
      case Action.Complete(t)       => t.writer.complete
      case Action.Fail(t, err)      => t.writer.fail(err)
    }

  /**
   * Pure fs2 scanner turning an upstream [[ResponseFrame]] stream into per-event [[Action]] batches.
   */
  private[response] def scan(
      targets: Map[RequestID, Target],
      maxBytes: Long,
      shouldStore: Boolean,
      maxBufferBytes: Long = ResponseBufferLimit.default.bytes
  ): Pipe[IO, ResponseFrame, List[Action]] =
    in =>
      def go(stream: Stream[IO, ResponseFrame], state: RouterState): Pull[IO, List[Action], Unit] =
        stream.pull.uncons1
          .handleErrorWith { err =>
            val (_, actions) = transition(state, Event.UpstreamError(err), maxBytes, shouldStore, maxBufferBytes)
            val emit         = if actions.nonEmpty then Pull.output1(actions) else Pull.done
            emit >> Pull.raiseError[IO](err)
          }
          .flatMap {
            case None =>
              val (_, actions) = transition(state, Event.Eof, maxBytes, shouldStore, maxBufferBytes)
              if actions.nonEmpty then Pull.output1(actions) else Pull.done
            case Some((frame, tail)) =>
              val (next, actions) = transition(state, Event.Frame(frame), maxBytes, shouldStore, maxBufferBytes)
              val emit            = if actions.nonEmpty then Pull.output1(actions) else Pull.done
              emit >> go(tail, next)
          }
      go(in, RouterState.initial(targets)).stream

  // ReplayTopic seals an open flight when its last subscriber leaves. Each count stream
  // starts with the current count, so a target that went idle earlier cannot be missed.
  private def allIdle(targets: NonEmptyList[Target]): IO[Either[Throwable, Unit]] =
    targets.traverse_(t => t.writer.subscribers.find(_ == 0).compile.drain).attempt

  def whileSubscribed[A](targets: NonEmptyList[Target])(work: IO[A]): IO[Option[A]] =
    Stream.eval(work).interruptWhen(allIdle(targets)).compile.last

  def route(
      targets: NonEmptyList[Target],
      upstream: ResponseStream,
      maxBytes: Long,
      shouldStore: Boolean,
      store: StoreFn,
      maxBufferBytes: Long = ResponseBufferLimit.default.bytes
  ): IO[Unit] =
    val targetsById = targets.toList.map(t => t.id -> t).toMap
    ResponseStream
      .raw(upstream)
      .through(scan(targetsById, maxBytes, shouldStore, maxBufferBytes))
      .evalMap(runActions(_, store))
      .interruptWhen(allIdle(targets))
      .compile
      .drain
      .guarantee(targets.traverse_(_.writer.abort.attempt.void))
