// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package cache

import cats.effect.Deferred
import cats.effect.FiberIO
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pull
import fs2.Stream
import java.io.IOException

/**
 * Shared in-flight response buffer populated by a single supervised upstream producer and consumed
 * uniformly by all callers (initiating client and concurrent followers alike) via [[subscribe]].
 *
 * Design invariants:
 *   - One read path for every caller: no separate leader `Channel`, no backpressure from slow
 *     readers, and no deadlock when the initiating client disconnects.
 *   - All signal rotations and terminal transitions run inside `IO.uncancelable` so waiting
 *     subscribers never miss a wakeup.
 *   - If a response exceeds `maxBytes`, the entry is removed from `inFlight` (no new subscribers,
 *     never stored in Caffeine) while already-attached subscribers finish reading cleanly without
 *     mid-stream truncation.
 *
 * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L378 Varnish ObjExtend]]
 * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L421 Varnish ObjWaitExtend]]
 */
final class InFlightEntry private (
    private val expectedId: RequestID,
    private val maxBytes: Long,
    private val shouldStore: Boolean,
    private val state: Ref[IO, InFlightEntry.EntryState],
    private val done: Deferred[IO, Unit],
    private val onAbort: Ref[IO, IO[Unit]]
):

  import InFlightEntry.*

  /**
   * Acquires a subscriber slot if this entry is still open (`Filling`), guaranteeing release via
   * [[unsubscribe]] when the enclosing `Resource` closes — even if the stream is never pulled.
   */
  def subscribeResource(onRemove: IO[Unit]): Resource[IO, Boolean] =
    Resource.make(
      state.modify { st =>
        st.status match
          case Status.Filling => (st.copy(subscribers = st.subscribers + 1), true)
          case _              => (st, false)
      }
    ) { acquired =>
      if acquired then unsubscribe(onRemove) else IO.unit
    }

  /**
   * Unregisters a subscriber. If no subscribers remain before TTFB (or after an uncacheable
   * overflow), atomically aborts the entry and invokes its attached abort hook if any.
   */
  private def unsubscribe(onRemove: IO[Unit]): IO[Unit] =
    IO.uncancelable { _ =>
      state
        .modify { st =>
          val remaining  = math.max(0, st.subscribers - 1)
          val shouldStop =
            remaining == 0 && (
              (st.status == Status.Filling && st.frames.isEmpty) ||
                st.status == Status.Overflowed ||
                st.status == Status.ErrorStreaming
            )
          if shouldStop then
            (
              st.copy(frames = Vector.empty, totalBytes = 0L, subscribers = 0, status = Status.Failed(None)),
              (Some(st.signal), true)
            )
          else (st.copy(subscribers = remaining), (None, false))
        }
        .flatMap { case (oldSig, shouldCancel) =>
          val notify = oldSig.traverse_(_.complete(()).void) *>
            (if shouldCancel then onRemove *> done.complete(()).void else IO.unit)
          val cancel =
            if shouldCancel then onAbort.get.flatten
            else IO.unit
          notify *> cancel
        }
    }

  /**
   * Appends a frame from the upstream producer, rotating `signal` atomically inside
   * `IO.uncancelable`. Returns `true` if the producer should continue feeding frames.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L378 Varnish ObjExtend]]
   */
  def append(frame: ResponseFrame, onRemove: IO[Unit]): IO[Boolean] =
    Deferred[IO, Unit].flatMap { nextSig =>
      IO.uncancelable { _ =>
        state
          .modify { st =>
            st.status match
              case Status.Filling =>
                if frame.isError then
                  if st.subscribers > 0 then
                    (
                      st.copy(
                        frames = st.frames :+ frame,
                        totalBytes = st.totalBytes + frame.byteSize,
                        status = Status.ErrorStreaming,
                        signal = nextSig
                      ),
                      AppendEffect.TransitionAndRemove(st.signal)
                    )
                  else
                    (
                      st.copy(frames = Vector.empty, totalBytes = 0L, status = Status.Failed(None)),
                      AppendEffect.Aborted(st.signal)
                    )
                else
                  val nextHeaderIdFirst =
                    if st.frames.isEmpty then frame.validHeaderId(expectedId).isDefined
                    else st.headerIdFirst
                  val nextBytes = st.totalBytes + frame.byteSize
                  if nextBytes > maxBytes then
                    if st.subscribers > 0 then
                      (
                        st.copy(
                          frames = st.frames :+ frame,
                          totalBytes = nextBytes,
                          headerIdFirst = nextHeaderIdFirst,
                          status = Status.Overflowed,
                          signal = nextSig
                        ),
                        AppendEffect.TransitionAndRemove(st.signal)
                      )
                    else
                      (
                        st.copy(frames = Vector.empty, totalBytes = 0L, status = Status.Failed(None)),
                        AppendEffect.Aborted(st.signal)
                      )
                  else
                    (
                      st.copy(
                        frames = st.frames :+ frame,
                        totalBytes = nextBytes,
                        headerIdFirst = nextHeaderIdFirst,
                        signal = nextSig
                      ),
                      AppendEffect.Appended(st.signal)
                    )

              case Status.Overflowed | Status.ErrorStreaming =>
                if st.subscribers > 0 then
                  (
                    st.copy(
                      frames = st.frames :+ frame,
                      totalBytes = st.totalBytes + frame.byteSize,
                      signal = nextSig
                    ),
                    AppendEffect.Appended(st.signal)
                  )
                else
                  (
                    st.copy(frames = Vector.empty, totalBytes = 0L, status = Status.Failed(None)),
                    AppendEffect.Aborted(st.signal)
                  )

              case Status.Done(_) | Status.ErrorDone | Status.Failed(_) =>
                (st, AppendEffect.Noop)
          }
          .flatMap:
            case AppendEffect.Appended(oldSig) =>
              oldSig.complete(()).void.as(true)
            case AppendEffect.TransitionAndRemove(oldSig) =>
              onRemove *> oldSig.complete(()).void.as(true)
            case AppendEffect.Aborted(oldSig) =>
              onRemove *> oldSig.complete(()).void *> done.complete(()).void.as(false)
            case AppendEffect.Noop =>
              IO.pure(false)
      }
    }

  /**
   * Finalizes the entry on `BodyEnd`: stores into Caffeine (if within `maxBytes`, `shouldStore`,
   * and valid `IDContext`) *before* transitioning to `Done` and calling `onRemove`.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L494 Varnish ObjSetState]]
   */
  def complete(
      end: ResponseFrame.BodyEnd,
      onStore: (Array[Byte], IDContext, Option[Chunk[Byte]]) => IO[Unit],
      onRemove: IO[Unit]
  ): IO[Unit] =
    state.get.flatMap { snap =>
      snap.status match
        case Status.Filling =>
          val total     = snap.totalBytes + end.byteSize
          val oversized = total > maxBytes
          val validCtx  = end.validId(total, expectedId)
          val allFrames = snap.frames :+ end

          val storeOp: IO[Option[SpliceInfo]] =
            if oversized then IO.pure(validCtx.map(ctx => SpliceInfo((ctx.from, ctx.to), end.metadata)))
            else
              validCtx match
                case Some(ctx) =>
                  val store =
                    if shouldStore then
                      val flat = ResponseFrame.flattenBytes(allFrames, total.toInt)
                      onStore(flat, ctx, end.metadata)
                    else IO.unit
                  store.as(Some(SpliceInfo((ctx.from, ctx.to), end.metadata)))
                case None =>
                  IO.pure(None)

          storeOp.flatMap { spliceInfo =>
            finishUncancelable(end, total, Status.Done(spliceInfo), onRemove)
          }

        case Status.Overflowed =>
          val total    = snap.totalBytes + end.byteSize
          val validCtx = end.validId(total, expectedId)
          val info     = validCtx.map(ctx => SpliceInfo((ctx.from, ctx.to), end.metadata))
          finishUncancelable(end, total, Status.Done(info), onRemove)

        case Status.ErrorStreaming =>
          finishUncancelable(end, snap.totalBytes + end.byteSize, Status.ErrorDone, onRemove)

        case Status.Done(_) | Status.ErrorDone | Status.Failed(_) =>
          IO.unit
    }

  /**
   * Finalizes an error response (`ErrorBodyEnd`), delivering it to the initiator while letting
   * followers fall back cleanly.
   */
  def completeError(end: ResponseFrame.ErrorBodyEnd, onRemove: IO[Unit]): IO[Unit] =
    IO.uncancelable { _ =>
      state
        .modify { st =>
          st.status match
            case Status.Filling | Status.Overflowed | Status.ErrorStreaming =>
              (
                st.copy(
                  frames = st.frames :+ end,
                  totalBytes = st.totalBytes + end.byteSize,
                  status = Status.ErrorDone
                ),
                Some(st.signal)
              )
            case _ => (st, None)
        }
        .flatMap { oldSig =>
          onRemove *> oldSig.traverse_(_.complete(()).void) *> done.complete(()).void
        }
    }

  /**
   * Completes the entry in one shot from pre-buffered frames (used for ID-last batch items whose
   * target entry is only known at `BodyEnd`).
   */
  def completeAll(
      prefixFrames: Vector[ResponseFrame],
      end: ResponseFrame.BodyEnd,
      totalBytes: Long,
      onStore: (Array[Byte], IDContext, Option[Chunk[Byte]]) => IO[Unit],
      onRemove: IO[Unit]
  ): IO[Unit] =
    val validCtx                        = end.validId(totalBytes, expectedId)
    val allFrames                       = prefixFrames :+ end
    val storeOp: IO[Option[SpliceInfo]] =
      validCtx match
        case Some(ctx) if totalBytes <= maxBytes && shouldStore =>
          val flat = ResponseFrame.flattenBytes(allFrames, totalBytes.toInt)
          onStore(flat, ctx, end.metadata).as(Some(SpliceInfo((ctx.from, ctx.to), end.metadata)))
        case Some(ctx) =>
          IO.pure(Some(SpliceInfo((ctx.from, ctx.to), end.metadata)))
        case None =>
          IO.pure(None)

    storeOp.flatMap { info =>
      IO.uncancelable { _ =>
        state
          .modify { st =>
            st.status match
              case Status.Filling =>
                (
                  st.copy(frames = allFrames, totalBytes = totalBytes, status = Status.Done(info)),
                  Some(st.signal)
                )
              case _ => (st, None)
          }
          .flatMap { oldSig =>
            onRemove *> oldSig.traverse_(_.complete(()).void) *> done.complete(()).void
          }
      }
    }

  /**
   * Resolves a reserved entry directly from a Caffeine [[ResponseCache.Entry]] (after winning
   * `putIfAbsent` and succeeding on the cache recheck).
   */
  def completeFromCache(entry: ResponseCache.Entry, onRemove: IO[Unit]): IO[Unit] =
    val valid      = IDContext.validBounds(entry.bounds._1, entry.bounds._2, entry.bytes.length)
    val nextStatus =
      if valid then Status.Done(Some(SpliceInfo(entry.bounds, entry.metadata)))
      else Status.Failed(None)
    val frames =
      if valid then
        Vector(
          ResponseFrame.Header(Chunk.empty),
          ResponseFrame.BodyEnd(
            Chunk.array(entry.bytes),
            Some(IDContext(entry.originalId, entry.bounds._1, entry.bounds._2)),
            entry.metadata
          )
        )
      else Vector.empty
    IO.uncancelable { _ =>
      state
        .modify { st =>
          st.status match
            case Status.Filling =>
              (st.copy(frames = frames, totalBytes = entry.bytes.length.toLong, status = nextStatus), Some(st.signal))
            case _ => (st, None)
        }
        .flatMap { oldSig =>
          onRemove *> oldSig.traverse_(_.complete(()).void) *> done.complete(()).void
        }
    }

  /**
   * Idempotently fails an incomplete entry and wakes all waiting subscribers.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L494 Varnish ObjSetState (BOS_FAILED)]]
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_hash.c#L910 Varnish HSH_Fail]]
   */
  def fail(err: Option[Throwable], onRemove: IO[Unit]): IO[Unit] =
    IO.uncancelable { _ =>
      state
        .modify { st =>
          st.status match
            case Status.Filling | Status.Overflowed | Status.ErrorStreaming =>
              (st.copy(frames = Vector.empty, totalBytes = 0L, status = Status.Failed(err)), Some(st.signal))
            case Status.Done(_) | Status.ErrorDone | Status.Failed(_) =>
              (st, None)
        }
        .flatMap { oldSig =>
          onRemove *> oldSig.traverse_(_.complete(()).void) *> done.complete(()).void
        }
    }

  /**
   * Streams frames from this entry to a subscriber:
   *   - `isInitiator = true`: receives the exact upstream stream (including error frames and
   *     upstream exceptions) immediately as frames arrive, with zero ID rewriting.
   *   - `isInitiator = false`: splices `id` into `Header` (if ID-first with valid bounds) and
   *     streams subsequent `Body` chunks zero-copy; otherwise waits once on `done` and splices
   *     `id` across the complete frame sequence via [[ResponseFrame.spliceIdAcrossFrames]]
   *     (zero-copy on untouched chunks). Falls back cleanly if the fill failed before emission.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L421 Varnish ObjWaitExtend]]
   */
  def subscribe(
      id: RequestID,
      isInitiator: Boolean,
      onFirstFrame: IO[Unit],
      fallback: => Stream[IO, ResponseFrame]
  ): Stream[IO, ResponseFrame] =
    def readInitiator(index: Int): Pull[IO, ResponseFrame, Unit] =
      Pull.eval(state.get).flatMap { st =>
        if index < st.frames.size then Pull.output1(st.frames(index)) >> readInitiator(index + 1)
        else
          st.status match
            case Status.Filling | Status.Overflowed | Status.ErrorStreaming =>
              Pull.eval(st.signal.get) >> readInitiator(index)
            case Status.Done(_) | Status.ErrorDone =>
              Pull.done
            case Status.Failed(Some(err)) =>
              Pull.raiseError[IO](err)
            case Status.Failed(None) =>
              Pull.raiseError[IO](new IOException("cached upstream producer aborted"))
      }

    def readFollower(cursor: FollowerCursor): Pull[IO, ResponseFrame, Unit] =
      Pull.eval(state.get).flatMap { st =>
        if !cursor.emittedAny then
          st.status match
            case Status.Done(Some(info)) =>
              val rewritten =
                ResponseFrame.spliceIdAcrossFrames(st.frames, info.bounds._1, info.bounds._2, id, info.metadata)
              Pull.eval(onFirstFrame) >> Pull.output(Chunk.from(rewritten)) >> Pull.done

            case Status.Done(None) | Status.ErrorStreaming | Status.ErrorDone | Status.Failed(_) =>
              fallback.pull.echo

            case Status.Filling | Status.Overflowed =>
              if st.frames.isEmpty then Pull.eval(st.signal.get) >> readFollower(cursor)
              else if st.headerIdFirst then
                st.frames(0) match
                  case ResponseFrame.Header(h, Some(ctx)) if ctx.isValidFor(h.size) =>
                    val (patched, fCtx) = ResponseFrame.spliceId(h, ctx.from, ctx.to, id)
                    Pull.eval(onFirstFrame) >>
                      Pull.output1(ResponseFrame.Header(patched, Some(fCtx))) >>
                      readFollower(FollowerCursor(index = 1, splicedCtx = Some(fCtx), emittedAny = true))
                  case _ =>
                    Pull.eval(done.get) >> readFollower(cursor)
              else
                // ID-last, split-ID, or standalone BodyEnd: wait once for completion so the ID can
                // be spliced across frame boundaries without emitting an unrewritable prefix.
                Pull.eval(done.get) >> readFollower(cursor)
        else if cursor.index < st.frames.size then
          st.frames(cursor.index) match
            case b: ResponseFrame.Body =>
              Pull.output1(b) >> readFollower(cursor.copy(index = cursor.index + 1))
            case ResponseFrame.BodyEnd(e, _, meta) =>
              Pull.output1(ResponseFrame.BodyEnd(e, cursor.splicedCtx, meta)) >> Pull.done
            case _ =>
              Pull.raiseError[IO](new IOException("cached leader stream unexpected frame"))
        else
          st.status match
            case Status.Filling | Status.Overflowed =>
              Pull.eval(st.signal.get) >> readFollower(cursor)
            case Status.Done(_) =>
              Pull.done
            case Status.ErrorStreaming | Status.ErrorDone | Status.Failed(_) =>
              Pull.raiseError[IO](new IOException("cached leader stream aborted"))
      }

    if isInitiator then readInitiator(0).stream
    else readFollower(FollowerCursor.Initial).stream

  /**
   * Attaches an idempotent abort hook (e.g. canceling an upstream producer fiber) invoked when
   * this entry aborts with zero remaining subscribers. If the entry has already aborted, invokes
   * `cancel` immediately.
   */
  def attachCancel(cancel: IO[Unit]): IO[Unit] =
    IO.uncancelable { _ =>
      onAbort.set(cancel) *>
        state.get.flatMap { st =>
          IO.whenA(st.status == Status.Failed(None))(cancel)
        }
    }

  private def finishUncancelable(
      end: ResponseFrame.BodyEnd,
      total: Long,
      doneStatus: Status,
      onRemove: IO[Unit]
  ): IO[Unit] =
    IO.uncancelable { _ =>
      state
        .modify { st =>
          st.status match
            case Status.Filling | Status.Overflowed | Status.ErrorStreaming =>
              (
                st.copy(frames = st.frames :+ end, totalBytes = total, status = doneStatus),
                Some(st.signal)
              )
            case Status.Done(_) | Status.ErrorDone | Status.Failed(_) =>
              (st, None)
        }
        .flatMap { oldSig =>
          onRemove *> oldSig.traverse_(_.complete(()).void) *> done.complete(()).void
        }
    }

object InFlightEntry:

  private final case class SpliceInfo(
      bounds: (Int, Int),
      metadata: Option[Chunk[Byte]]
  )

  private enum Status:
    case Filling
    case Overflowed
    case ErrorStreaming
    case Done(spliceInfo: Option[SpliceInfo])
    case ErrorDone
    case Failed(error: Option[Throwable])

  private enum AppendEffect:
    case Appended(oldSignal: Deferred[IO, Unit])
    case TransitionAndRemove(oldSignal: Deferred[IO, Unit])
    case Aborted(oldSignal: Deferred[IO, Unit])
    case Noop

  private final case class EntryState(
      frames: Vector[ResponseFrame],
      totalBytes: Long,
      subscribers: Int,
      headerIdFirst: Boolean,
      status: Status,
      signal: Deferred[IO, Unit]
  )

  private final case class FollowerCursor(
      index: Int,
      splicedCtx: Option[IDContext],
      emittedAny: Boolean
  )

  private object FollowerCursor:
    val Initial: FollowerCursor = FollowerCursor(index = 0, splicedCtx = None, emittedAny = false)

  def create(expectedId: RequestID, maxBytes: Long, shouldStore: Boolean): IO[InFlightEntry] =
    for
      sig  <- Deferred[IO, Unit]
      done <- Deferred[IO, Unit]
      ref  <- Ref.of[IO, EntryState](
        EntryState(Vector.empty, 0L, subscribers = 0, headerIdFirst = false, Status.Filling, sig)
      )
      abort <- Ref.of[IO, IO[Unit]](IO.unit)
    yield new InFlightEntry(expectedId, maxBytes, shouldStore, ref, done, abort)

  /**
   * Spawns a supervised upstream producer fiber that feeds `upstream` into `entry`.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_fetch.c#L612 Varnish vbf_stp_fetchbody]]
   */
  def runProducer(
      entry: InFlightEntry,
      upstream: Stream[IO, ResponseFrame],
      supervisor: Supervisor[IO],
      onStore: (Array[Byte], IDContext, Option[Chunk[Byte]]) => IO[Unit],
      onRemove: IO[Unit]
  ): IO[FiberIO[Unit]] =
    def pump(s: Stream[IO, ResponseFrame]): Pull[IO, Nothing, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty => pump(rest)
        case Some((chunk, rest))                  =>
          def step(idx: Int): Pull[IO, Nothing, Boolean] =
            if idx >= chunk.size then Pull.pure(true)
            else
              chunk(idx) match
                case e: ResponseFrame.BodyEnd =>
                  Pull.eval(entry.complete(e, onStore, onRemove)) >> step(idx + 1)
                case errEnd: ResponseFrame.ErrorBodyEnd =>
                  Pull.eval(entry.completeError(errEnd, onRemove)) >> step(idx + 1)
                case frame =>
                  Pull.eval(entry.append(frame, onRemove)).flatMap { keepGoing =>
                    if keepGoing then step(idx + 1) else Pull.pure(false)
                  }

          step(0).flatMap(keepGoing => if keepGoing then pump(rest) else Pull.done)
        case None => Pull.done

    val program =
      (pump(upstream).stream.compile.drain *>
        entry.fail(Some(new IOException("upstream stream ended without BodyEnd")), onRemove))
        .handleErrorWith(err => entry.fail(Some(err), onRemove))
        .guarantee(entry.fail(None, onRemove))

    supervisor.supervise(program).flatTap(fiber => entry.attachCancel(fiber.cancel))
