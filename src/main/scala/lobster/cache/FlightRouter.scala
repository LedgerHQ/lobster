// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package cache

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource.ExitCase
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import java.io.IOException
import lobster.core.Singleflight
import lobster.core.Singleflight.FlightWriter

/**
 * Total, pure Mealy state machine and fs2 interpreter that routes an upstream [[ResponseFrame]]
 * stream into one or more [[FlightWriter]] targets (single or batched), bounded by `maxBytes` for
 * both Caffeine storage and [[lobster.core.ReplayTopic]] replay-head retention.
 *
 * Every lifecycle signal ([[Event.Frame]], [[Event.Eof]], [[Event.UpstreamError]],
 * [[Event.Canceled]]) is modeled as an explicit event handled exhaustively by [[transition]].
 */
private[lobster] object FlightRouter:

  final case class Target(wr: WireRequest, key: ResponseCache.Key, writer: FlightWriter[ResponseFrame])

  /**
   * Per-target byte/cache tracking while streaming a non-error result object.
   */
  enum StreamAcc:
    case Accumulating(frames: Vector[ResponseFrame], bytes: Long)
    case CountingReplay(bytes: Long)
    case ReplayStopped

  object StreamAcc:
    def initial(shouldStore: Boolean): StreamAcc =
      if shouldStore then Accumulating(Vector.empty, 0L) else CountingReplay(0L)

  /**
   * Current JSON object framing phase inside [[RouterState.Active]].
   */
  enum ObjectPhase:
    case Idle
    case StreamingResult(target: Target, acc: StreamAcc)
    case StreamingError(target: Target)
    case BufferingResult(frames: Vector[ResponseFrame], bytes: Long)
    case BufferingError(frames: Vector[ResponseFrame])
    case Skipping

  /**
   * What unanswered targets receive at [[Event.Eof]].
   */
  enum EofFallback:
    case Truncated
    case UncorrelatedError(frames: NonEmptyList[ResponseFrame])

  /**
   * Top-level router state: either actively routing or permanently [[Closed]] (absorbing sink).
   */
  enum RouterState:
    case Active(
        phase: ObjectPhase,
        remaining: Map[RequestID, Target],
        eofFallback: EofFallback
    )
    case Closed

  object RouterState:
    def initial(targets: Map[RequestID, Target]): RouterState =
      Active(ObjectPhase.Idle, targets, EofFallback.Truncated)

  /**
   * Closed input alphabet for [[transition]].
   */
  enum Event:
    case Frame(frame: ResponseFrame)
    case Eof
    case UpstreamError(err: Throwable)
    case Canceled

  /**
   * Closed output alphabet emitted by [[transition]] and executed by [[runActions]].
   */
  enum Action:
    case Evict(target: Target)
    case EvictAndStopReplay(target: Target)
    case Store(target: Target, frames: Vector[ResponseFrame], totalBytes: Long, end: ResponseFrame.BodyEnd)
    case Publish(target: Target, frame: ResponseFrame)
    case Complete(target: Target)
    case Fail(target: Target, err: Throwable)
    case Abort(target: Target)

  type StoreFn = (Target, Array[Byte], IDContext, Option[Chunk[Byte]]) => IO[Unit]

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
        if nextBytes > maxBytes then (StreamAcc.ReplayStopped, List(Action.EvictAndStopReplay(t)))
        else
          val nextFrames  = frames :+ frame
          val storeAction = frame match
            case end: ResponseFrame.BodyEnd if shouldStore =>
              List(Action.Store(t, nextFrames, nextBytes, end))
            case _ => Nil
          (StreamAcc.Accumulating(nextFrames, nextBytes), storeAction)

      case StreamAcc.CountingReplay(bytes) =>
        val nextBytes = bytes + frame.byteSize
        if nextBytes > maxBytes then (StreamAcc.ReplayStopped, List(Action.EvictAndStopReplay(t)))
        else (StreamAcc.CountingReplay(nextBytes), Nil)

      case StreamAcc.ReplayStopped =>
        (StreamAcc.ReplayStopped, Nil)

    val completeAction = if isEnd then List(Action.Complete(t)) else Nil
    (nextAcc, preActions ++ List(Action.Publish(t, frame)) ++ completeAction)

  /**
   * Total transition function `(RouterState, Event) => (RouterState, List[Action])`.
   * Every `(ObjectPhase, ResponseFrame)` cell and every terminal event is explicitly decided.
   */
  def transition(
      state: RouterState,
      event: Event,
      maxBytes: Long,
      shouldStore: Boolean
  ): (RouterState, List[Action]) =
    state match
      case RouterState.Closed         => (RouterState.Closed, Nil)
      case active: RouterState.Active =>
        event match
          case Event.Eof =>
            val midObjectTarget: Option[Target] = active.phase match
              case ObjectPhase.StreamingResult(t, _) => Some(t)
              case ObjectPhase.StreamingError(t)     => Some(t)
              case ObjectPhase.Idle | ObjectPhase.BufferingResult(_, _) | ObjectPhase.BufferingError(_) |
                  ObjectPhase.Skipping =>
                None

            val midActions =
              midObjectTarget.toList.map(t => Action.Fail(t, new IOException("upstream stream ended mid-object")))
            val restTargets = midObjectTarget match
              case Some(t) => active.remaining - t.wr.id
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

          case Event.Canceled =>
            (RouterState.Closed, active.remaining.values.toList.map(Action.Abort(_)))

          case Event.Frame(frame) =>
            stepFrame(active, frame, maxBytes, shouldStore)

  private def stepFrame(
      st: RouterState.Active,
      frame: ResponseFrame,
      maxBytes: Long,
      shouldStore: Boolean
  ): (RouterState.Active, List[Action]) =
    import ObjectPhase.*

    def soleTarget(rem: Map[RequestID, Target]): Option[Target] =
      if rem.size == 1 then Some(rem.values.head) else None

    def resolve(rem: Map[RequestID, Target], id: Option[IDContext]): Option[Target] =
      id match
        case Some(ctx) => rem.get(ctx.value)
        case None      => soleTarget(rem)

    def recordFallbackError(frames: NonEmptyList[ResponseFrame]): EofFallback =
      st.eofFallback match
        case EofFallback.Truncated                   => EofFallback.UncorrelatedError(frames)
        case existing: EofFallback.UncorrelatedError => existing

    def failStreaming(t: Target, reason: String): (RouterState.Active, List[Action]) =
      (st.copy(phase = Idle, remaining = st.remaining - t.wr.id), List(Action.Fail(t, new IOException(reason))))

    def startHeader(base: RouterState.Active, h: ResponseFrame.Header): (RouterState.Active, List[Action]) =
      h.id match
        case Some(ctx) =>
          base.remaining.get(ctx.value) match
            case Some(t) =>
              val (acc, actions) =
                stepResultAcc(t, StreamAcc.initial(shouldStore), h, maxBytes, shouldStore, isEnd = false)
              (base.copy(phase = StreamingResult(t, acc)), actions)
            case None =>
              (base.copy(phase = Skipping), Nil)
        case None =>
          soleTarget(base.remaining) match
            case Some(t) =>
              val (acc, actions) =
                stepResultAcc(t, StreamAcc.initial(shouldStore), h, maxBytes, shouldStore, isEnd = false)
              (base.copy(phase = StreamingResult(t, acc)), actions)
            case None =>
              (base.copy(phase = BufferingResult(Vector(h), h.chunk.size.toLong)), Nil)

    def startErrorHeader(base: RouterState.Active, eh: ResponseFrame.ErrorHeader): (RouterState.Active, List[Action]) =
      soleTarget(base.remaining) match
        case Some(t) =>
          (base.copy(phase = StreamingError(t)), List(Action.Evict(t), Action.Publish(t, eh)))
        case None =>
          (base.copy(phase = BufferingError(Vector(eh))), Nil)

    def finishBufferedResult(
        t: Target,
        frames: Vector[ResponseFrame],
        total: Long,
        end: ResponseFrame.BodyEnd
    ): (RouterState.Active, List[Action]) =
      val pre =
        if total > maxBytes then List(Action.EvictAndStopReplay(t))
        else if shouldStore then List(Action.Store(t, frames, total, end))
        else Nil
      val actions = pre ++ frames.map(Action.Publish(t, _)) :+ Action.Complete(t)
      (st.copy(phase = Idle, remaining = st.remaining - t.wr.id), actions)

    def finishBufferedError(
        t: Target,
        frames: Vector[ResponseFrame]
    ): (RouterState.Active, List[Action]) =
      val actions = (Action.Evict(t) :: frames.map(Action.Publish(t, _)).toList) :+ Action.Complete(t)
      (st.copy(phase = Idle, remaining = st.remaining - t.wr.id), actions)

    (st.phase, frame) match
      // --- Starting frames from Streaming*: fail poisoned target first, then start new object ---
      case (StreamingResult(t, _), h: ResponseFrame.Header) =>
        val (afterFail, failActs) = failStreaming(t, "upstream started new object before BodyEnd")
        val (next, startActs)     = startHeader(afterFail, h)
        (next, failActs ++ startActs)
      case (StreamingError(t), h: ResponseFrame.Header) =>
        val (afterFail, failActs) = failStreaming(t, "upstream started new object before ErrorBodyEnd")
        val (next, startActs)     = startHeader(afterFail, h)
        (next, failActs ++ startActs)
      case (StreamingResult(t, _), eh: ResponseFrame.ErrorHeader) =>
        val (afterFail, failActs) = failStreaming(t, "upstream started new error object before BodyEnd")
        val (next, startActs)     = startErrorHeader(afterFail, eh)
        (next, failActs ++ startActs)
      case (StreamingError(t), eh: ResponseFrame.ErrorHeader) =>
        val (afterFail, failActs) = failStreaming(t, "upstream started new error object before ErrorBodyEnd")
        val (next, startActs)     = startErrorHeader(afterFail, eh)
        (next, failActs ++ startActs)

      // --- Starting frames from non-streaming phases ---
      case (Idle | BufferingResult(_, _) | BufferingError(_) | Skipping, h: ResponseFrame.Header) =>
        startHeader(st, h)
      case (Idle | BufferingResult(_, _) | BufferingError(_) | Skipping, eh: ResponseFrame.ErrorHeader) =>
        startErrorHeader(st, eh)

      // --- Idle ---
      case (Idle, _: ResponseFrame.Body | _: ResponseFrame.ErrorBody) =>
        (st, Nil)
      case (Idle, e: ResponseFrame.BodyEnd) =>
        resolve(st.remaining, e.id) match
          case Some(t) =>
            val (_, actions) = stepResultAcc(t, StreamAcc.initial(shouldStore), e, maxBytes, shouldStore, isEnd = true)
            (st.copy(phase = Idle, remaining = st.remaining - t.wr.id), actions)
          case None => (st, Nil)
      case (Idle, errEnd: ResponseFrame.ErrorBodyEnd) =>
        errEnd.id match
          case Some(ctx) =>
            st.remaining.get(ctx.value) match
              case Some(t) =>
                (
                  st.copy(phase = Idle, remaining = st.remaining - t.wr.id),
                  List(Action.Evict(t), Action.Publish(t, errEnd), Action.Complete(t))
                )
              case None => (st, Nil)
          case None =>
            (st.copy(phase = Idle, eofFallback = recordFallbackError(NonEmptyList.one(errEnd))), Nil)

      // --- StreamingResult(t, acc) ---
      case (StreamingResult(t, acc), b: ResponseFrame.Body) =>
        val (nextAcc, actions) = stepResultAcc(t, acc, b, maxBytes, shouldStore, isEnd = false)
        (st.copy(phase = StreamingResult(t, nextAcc)), actions)
      case (StreamingResult(t, acc), e: ResponseFrame.BodyEnd) =>
        if e.id.forall(_.value == t.wr.id) then
          val (_, actions) = stepResultAcc(t, acc, e, maxBytes, shouldStore, isEnd = true)
          (st.copy(phase = Idle, remaining = st.remaining - t.wr.id), actions)
        else failStreaming(t, "upstream BodyEnd id mismatched active target")
      case (StreamingResult(t, _), _: ResponseFrame.ErrorBody | _: ResponseFrame.ErrorBodyEnd) =>
        failStreaming(t, "upstream emitted error frame inside result object")

      // --- StreamingError(t) ---
      case (StreamingError(t), eb: ResponseFrame.ErrorBody) =>
        (st, List(Action.Publish(t, eb)))
      case (StreamingError(t), errEnd: ResponseFrame.ErrorBodyEnd) =>
        if errEnd.id.forall(_.value == t.wr.id) then
          (
            st.copy(phase = Idle, remaining = st.remaining - t.wr.id),
            List(Action.Publish(t, errEnd), Action.Complete(t))
          )
        else failStreaming(t, "upstream ErrorBodyEnd id mismatched active target")
      case (StreamingError(t), _: ResponseFrame.Body | _: ResponseFrame.BodyEnd) =>
        failStreaming(t, "upstream emitted result frame inside error object")

      // --- BufferingResult(frames, bytes) ---
      case (BufferingResult(frames, bytes), b: ResponseFrame.Body) =>
        (st.copy(phase = BufferingResult(frames :+ b, bytes + b.chunk.size)), Nil)
      case (BufferingResult(frames, bytes), e: ResponseFrame.BodyEnd) =>
        resolve(st.remaining, e.id) match
          case Some(t) => finishBufferedResult(t, frames :+ e, bytes + e.chunk.size, e)
          case None    => (st.copy(phase = Idle), Nil)
      case (BufferingResult(_, _), _: ResponseFrame.ErrorBody | _: ResponseFrame.ErrorBodyEnd) =>
        (st.copy(phase = Idle), Nil)

      // --- BufferingError(frames) ---
      case (BufferingError(frames), eb: ResponseFrame.ErrorBody) =>
        (st.copy(phase = BufferingError(frames :+ eb)), Nil)
      case (BufferingError(frames), errEnd: ResponseFrame.ErrorBodyEnd) =>
        errEnd.id match
          case Some(ctx) =>
            st.remaining.get(ctx.value) match
              case Some(t) => finishBufferedError(t, frames :+ errEnd)
              case None    => (st.copy(phase = Idle), Nil)
          case None =>
            val errFrames = NonEmptyList.fromList(frames.toList) match
              case Some(nel) => nel.append(errEnd)
              case None      => NonEmptyList.one(errEnd)
            (st.copy(phase = Idle, eofFallback = recordFallbackError(errFrames)), Nil)
      case (BufferingError(_), _: ResponseFrame.Body | _: ResponseFrame.BodyEnd) =>
        (st.copy(phase = Idle), Nil)

      // --- Skipping ---
      case (Skipping, _: ResponseFrame.Body | _: ResponseFrame.ErrorBody) =>
        (st, Nil)
      case (Skipping, _: ResponseFrame.BodyEnd | _: ResponseFrame.ErrorBodyEnd) =>
        (st.copy(phase = Idle), Nil)

  private def runActions(actions: List[Action], store: StoreFn): IO[Unit] =
    actions.traverse_ {
      case Action.Evict(t)                   => t.writer.evict
      case Action.EvictAndStopReplay(t)      => t.writer.evictAndStopReplay
      case Action.Store(t, frames, bytes, e) =>
        e.validId(bytes, t.wr.id).traverse_ { ctx =>
          store(t, Chunk.concat(frames.map(_.bytes)).toArray, ctx, e.metadata)
        }
      case Action.Publish(t, frame) => t.writer.publish(frame)
      case Action.Complete(t)       => t.writer.complete
      case Action.Fail(t, err)      => t.writer.fail(err)
      case Action.Abort(t)          => t.writer.abort
    }

  def launch(
      singleflight: Singleflight[ResponseCache.Key, RequestID, ResponseCache.Entry, ResponseFrame],
      targetsById: Map[RequestID, Target],
      upstream: Stream[IO, ResponseFrame],
      maxBytes: Long,
      shouldStore: Boolean,
      store: StoreFn
  ): IO[Unit] =
    val targets = targetsById.values.toList
    val allIdle =
      if targets.size == 1 then targets.head.writer.subscribers.map(_ == 0)
      else
        Stream
          .emits(targets.zipWithIndex.map { (t, i) => t.writer.subscribers.map(i -> _) })
          .parJoinUnbounded
          .scan(Map.empty[Int, Int])(_ + _)
          .collect { case counts if counts.size == targets.size => counts.values.forall(_ == 0) }

    val program =
      Ref.of[IO, RouterState](RouterState.initial(targetsById)).flatMap { stateRef =>
        def drive(ev: Event): IO[Unit] =
          IO.uncancelable { _ =>
            stateRef
              .modify(st => transition(st, ev, maxBytes, shouldStore))
              .flatMap(runActions(_, store))
          }

        upstream
          .evalTap(f => drive(Event.Frame(f)))
          .onFinalizeCase {
            case ExitCase.Succeeded    => drive(Event.Eof)
            case ExitCase.Errored(err) => drive(Event.UpstreamError(err))
            case ExitCase.Canceled     => drive(Event.Canceled)
          }
          .interruptWhen(allIdle)
          .compile
          .drain
      }

    singleflight.launch(targets.map(_.writer))(program)
