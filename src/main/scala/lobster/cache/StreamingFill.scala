// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package cache

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pull
import fs2.Stream
import java.io.IOException

/**
 * Varnish-style *stream-while-fetch* buffer for a single in-flight cache fill.
 *
 * The leader appends cacheable frames (`Header`, `Body`, `BodyEnd`) as they stream from upstream,
 * rotating a `Deferred[IO, Unit]` signal on every state change (inside an `IO.uncancelable`
 * section so followers never miss a wakeup). Concurrent followers arriving at any point from
 * `t = 0` until `BodyEnd` read already-buffered frames at their own independent cursor:
 *   - ID-first responses (`Header(_, Some(ctx))` with valid bounds): followers stream immediately
 *     from frame 0 (splicing their `RequestID` into `Header`, zero-copy on `Body`).
 *   - ID-last or cross-frame split-ID responses (`Header(_, None)`): followers wait on `done`
 *     until `BodyEnd` and splice their `RequestID` over the complete object bytes, preventing
 *     mid-object failures when `"id"` spans frame boundaries.
 *   - Responses exceeding `cache.maxBytes`: removed from `inFlight` and skipped from Caffeine;
 *     started ID-first followers still receive all remaining frames until `BodyEnd` (no
 *     truncation), while unstarted/ID-last followers fall back cleanly.
 *
 * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L378 Varnish ObjExtend]]
 * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L421 Varnish ObjWaitExtend]]
 */
final class StreamingFill private (
    private val state: Ref[IO, StreamingFill.FillState],
    private val done: Deferred[IO, Unit]
):

  import StreamingFill.*

  /**
   * Registers a follower if this fill is still accepting new readers (`Filling`).
   * Callers must pair every `true` result with [[removeFollower]] inside a `Resource` / `bracket`.
   */
  def addFollower: IO[Boolean] =
    state.modify { st =>
      st.status match
        case FillStatus.Filling => (st.copy(followers = st.followers + 1), true)
        case _                  => (st, false)
    }

  /**
   * Unregisters a follower. If this fill had overflowed `maxBytes` and the last follower leaves,
   * drops buffered frames and transitions to `Aborted` so the leader can stop buffering.
   */
  def removeFollower: IO[Unit] =
    IO.uncancelable { _ =>
      state
        .modify { st =>
          val nextFollowers = math.max(0, st.followers - 1)
          if nextFollowers == 0 && st.status == FillStatus.Overflowed then
            (
              st.copy(frames = Vector.empty, totalBytes = 0L, followers = 0, status = FillStatus.Aborted),
              Some(st.signal)
            )
          else (st.copy(followers = nextFollowers), None)
        }
        .flatMap {
          case Some(oldSig) => oldSig.complete(()).void *> done.complete(()).void
          case None         => IO.unit
        }
    }

  /**
   * Atomically aborts this fill *only* if no frames have arrived yet and no followers are
   * attached. Returns `true` iff this call transitioned the fill to `Aborted` (so the caller may
   * safely cancel the upstream producer fiber without racing a newly-joined follower or TTFB).
   */
  def tryAbortIfIdle(onRemove: IO[Unit]): IO[Boolean] =
    IO.uncancelable { _ =>
      state
        .modify { st =>
          if st.status == FillStatus.Filling && st.frames.isEmpty && st.followers == 0 then
            (st.copy(frames = Vector.empty, totalBytes = 0L, status = FillStatus.Aborted), Some(st.signal))
          else (st, None)
        }
        .flatMap {
          case Some(oldSig) => onRemove *> oldSig.complete(()).void *> done.complete(()).void.as(true)
          case None         => IO.pure(false)
        }
    }

  /**
   * Appends a `Header` or `Body` frame, waking waiting followers atomically.
   *
   * When `maxBytes` is exceeded:
   *   - If an ID-first header was already published and followers are attached, removes from
   *     `inFlight` (`onRemove`) and transitions to `Overflowed` so started followers still receive
   *     all remaining frames without truncation (and the response is not cached).
   *   - Otherwise (no followers, or ID-last where no follower has emitted bytes yet), aborts and
   *     drops buffered frames so the leader stops buffering and waiting followers fall back.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L378 Varnish ObjExtend]]
   */
  def append(frame: ResponseFrame, maxBytes: Long, expectedId: RequestID)(onRemove: IO[Unit]): IO[Boolean] =
    Deferred[IO, Unit].flatMap { nextSig =>
      IO.uncancelable { _ =>
        state
          .modify { st =>
            st.status match
              case FillStatus.Filling =>
                val nextHeaderIdFirst =
                  if st.frames.isEmpty then hasValidHeaderId(frame, expectedId) else st.headerIdFirst
                val nextBytes = st.totalBytes + frame.byteSize
                if nextBytes > maxBytes then
                  if st.frames.nonEmpty && st.headerIdFirst && st.followers > 0 then
                    // Started ID-first followers need the rest of the stream to avoid mid-object truncation.
                    (
                      st.copy(
                        frames = st.frames :+ frame,
                        totalBytes = nextBytes,
                        status = FillStatus.Overflowed,
                        signal = nextSig
                      ),
                      AppendTransition.Overflowed(st.signal)
                    )
                  else
                    (
                      st.copy(frames = Vector.empty, totalBytes = 0L, status = FillStatus.Aborted),
                      AppendTransition.Aborted(st.signal)
                    )
                else
                  (
                    st.copy(
                      frames = st.frames :+ frame,
                      totalBytes = nextBytes,
                      headerIdFirst = nextHeaderIdFirst,
                      signal = nextSig
                    ),
                    AppendTransition.Appended(st.signal)
                  )

              case FillStatus.Overflowed =>
                if st.followers > 0 then
                  (
                    st.copy(
                      frames = st.frames :+ frame,
                      totalBytes = st.totalBytes + frame.byteSize,
                      signal = nextSig
                    ),
                    AppendTransition.Appended(st.signal)
                  )
                else
                  (
                    st.copy(frames = Vector.empty, totalBytes = 0L, status = FillStatus.Aborted),
                    AppendTransition.Aborted(st.signal)
                  )

              case FillStatus.Done(_, _) | FillStatus.Aborted =>
                (st, AppendTransition.Noop)
          }
          .flatMap:
            case AppendTransition.Appended(oldSig) =>
              oldSig.complete(()).void.as(true)
            case AppendTransition.Overflowed(oldSig) =>
              onRemove *> oldSig.complete(()).void.as(true)
            case AppendTransition.Aborted(oldSig) =>
              onRemove *> oldSig.complete(()).void *> done.complete(()).void.as(false)
            case AppendTransition.Noop =>
              IO.pure(false)
      }
    }

  /**
   * Finalizes the fill on `BodyEnd`:
   *   - Validates `IDContext` bounds and `expectedId` before publishing or caching.
   *   - When `shouldStore` is true and within `maxBytes`, flattens bytes once and runs `onComplete`
   *     (`cache.put`) *before* transitioning to `Done` and running `onRemove`, eliminating any race
   *     between streaming and cached reads.
   *   - When `shouldStore` is false (`ttl <= 0`), skips array materialization completely unless a
   *     follower actually needs a full-object splice (ID-last).
   *   - If `BodyEnd` crosses `maxBytes` while ID-first followers are active, finishes delivering
   *     `BodyEnd` without caching (no truncation).
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L378 Varnish ObjExtend (final)]]
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L494 Varnish ObjSetState]]
   */
  def complete(
      end: ResponseFrame.BodyEnd,
      maxBytes: Long,
      expectedId: RequestID,
      shouldStore: Boolean
  )(
      onComplete: (Array[Byte], IDContext) => IO[Unit],
      onRemove: IO[Unit]
  ): IO[Unit] =
    state.get.flatMap { snap =>
      snap.status match
        case FillStatus.Filling =>
          val total     = snap.totalBytes + end.byteSize
          val oversized = total > maxBytes
          val validCtx  = validBodyEndId(end.id, total, expectedId)
          val allFrames = snap.frames :+ end

          if oversized then
            if snap.headerIdFirst && snap.followers > 0 then
              finishUncancelable(
                end = end,
                total = total,
                doneStatus = FillStatus.Done(None, None),
                onRemove = onRemove
              )
            else abort(onRemove)
          else
            validCtx match
              case Some(ctx) if shouldStore =>
                val flat    = flattenBytes(allFrames, total.toInt)
                val payload = CompletedPayload(flat, (ctx.from, ctx.to), end.metadata)
                onComplete(flat, ctx) *>
                  finishUncancelable(
                    end = end,
                    total = total,
                    doneStatus = FillStatus.Done(Some(payload), Some(SpliceInfo((ctx.from, ctx.to), end.metadata))),
                    onRemove = onRemove
                  )
              case Some(ctx) =>
                // Zero-TTL mode: skip copying into an Array[Byte]; ID-last followers flatten lazily if needed.
                finishUncancelable(
                  end = end,
                  total = total,
                  doneStatus = FillStatus.Done(None, Some(SpliceInfo((ctx.from, ctx.to), end.metadata))),
                  onRemove = onRemove
                )
              case None =>
                // Invalid or missing ID span: do not cache or publish a completed payload.
                // Started ID-first followers still receive BodyEnd; unstarted followers fall back.
                finishUncancelable(
                  end = end,
                  total = total,
                  doneStatus = FillStatus.Done(None, None),
                  onRemove = onRemove
                )

        case FillStatus.Overflowed =>
          // Already removed from inFlight and non-cacheable; deliver BodyEnd to started followers.
          finishUncancelable(
            end = end,
            total = snap.totalBytes + end.byteSize,
            doneStatus = FillStatus.Done(None, None),
            onRemove = onRemove
          )

        case FillStatus.Done(_, _) | FillStatus.Aborted =>
          IO.unit
    }

  /**
   * Completes a fill in one shot from a pre-buffered frame sequence (used for ID-last batch items
   * whose target `StreamingFill` is only identified when `BodyEnd` arrives).
   */
  def completeAll(
      prefixFrames: Vector[ResponseFrame],
      end: ResponseFrame.BodyEnd,
      totalBytes: Long,
      maxBytes: Long,
      expectedId: RequestID,
      shouldStore: Boolean
  )(
      onComplete: (Array[Byte], IDContext) => IO[Unit],
      onRemove: IO[Unit]
  ): IO[Unit] =
    if totalBytes > maxBytes then abort(onRemove)
    else
      validBodyEndId(end.id, totalBytes, expectedId) match
        case None      => abort(onRemove)
        case Some(ctx) =>
          val allFrames                           = prefixFrames :+ end
          val storeAndStatus: IO[FillStatus.Done] =
            if shouldStore then
              val flat    = flattenBytes(allFrames, totalBytes.toInt)
              val payload = CompletedPayload(flat, (ctx.from, ctx.to), end.metadata)
              onComplete(flat, ctx).as(
                FillStatus.Done(Some(payload), Some(SpliceInfo((ctx.from, ctx.to), end.metadata)))
              )
            else IO.pure(FillStatus.Done(None, Some(SpliceInfo((ctx.from, ctx.to), end.metadata))))

          storeAndStatus.flatMap { doneStatus =>
            IO.uncancelable { _ =>
              state
                .modify { st =>
                  st.status match
                    case FillStatus.Filling =>
                      (
                        st.copy(frames = allFrames, totalBytes = totalBytes, status = doneStatus),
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
   * Resolves a newly reserved fill directly from an already-cached [[ResponseCache.Entry]] (used
   * when a double-check of Caffeine succeeds right after winning `inFlight.putIfAbsent`).
   */
  def completeFromCache(entry: ResponseCache.Entry, onRemove: IO[Unit]): IO[Unit] =
    val valid  = validBounds(entry.bounds._1, entry.bounds._2, entry.bytes.length)
    val status =
      if valid then
        FillStatus.Done(
          Some(CompletedPayload(entry.bytes, entry.bounds, entry.metadata)),
          Some(SpliceInfo(entry.bounds, entry.metadata))
        )
      else FillStatus.Aborted
    IO.uncancelable { _ =>
      state
        .modify { st =>
          st.status match
            case FillStatus.Filling => (st.copy(status = status), Some(st.signal))
            case _                  => (st, None)
        }
        .flatMap { oldSig =>
          onRemove *> oldSig.traverse_(_.complete(()).void) *> done.complete(()).void
        }
    }

  /**
   * Idempotently aborts an incomplete fill and wakes all waiting followers.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L494 Varnish ObjSetState (BOS_FAILED)]]
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_hash.c#L910 Varnish HSH_Fail]]
   */
  def abort(onRemove: IO[Unit]): IO[Unit] =
    IO.uncancelable { _ =>
      state
        .modify { st =>
          st.status match
            case FillStatus.Filling | FillStatus.Overflowed =>
              (st.copy(frames = Vector.empty, totalBytes = 0L, status = FillStatus.Aborted), Some(st.signal))
            case FillStatus.Done(_, _) | FillStatus.Aborted =>
              (st, None)
        }
        .flatMap { oldSig =>
          onRemove *> oldSig.traverse_(_.complete(()).void) *> done.complete(()).void
        }
    }

  /**
   * Streams frames to a registered follower at an independent cursor, splicing `id` into `Header`
   * (for ID-first responses) or over the complete response bytes on `BodyEnd` (for ID-last or
   * cross-frame split-ID responses). If the fill aborts or fails validation before any frame is
   * emitted, seamlessly runs `fallback`.
   *
   * Caller must hold a follower registration from [[addFollower]] and release it via
   * [[removeFollower]] in its enclosing `Resource` / `bracket`.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L421 Varnish ObjWaitExtend]]
   */
  def follow(
      id: RequestID,
      onFirstFrame: IO[Unit],
      fallback: => Stream[IO, ResponseFrame]
  ): Stream[IO, ResponseFrame] =
    def emitCompleted(
        bytes: Array[Byte],
        bounds: (Int, Int),
        metadata: Option[Chunk[Byte]]
    ): Pull[IO, ResponseFrame, Unit] =
      val frames = ResponseFrame.withId(bytes, bounds, id, metadata)
      Pull.eval(onFirstFrame) >> Pull.output(frames) >> Pull.done

    def loop(cursor: FollowerCursor): Pull[IO, ResponseFrame, Unit] =
      Pull.eval(state.get).flatMap { st =>
        if !cursor.emittedAny then
          st.status match
            case FillStatus.Done(Some(payload), _) =>
              emitCompleted(payload.bytes, payload.bounds, payload.metadata)

            case FillStatus.Done(None, Some(info)) =>
              val flat = flattenBytes(st.frames, st.totalBytes.toInt)
              emitCompleted(flat, info.bounds, info.metadata)

            case FillStatus.Done(None, None) | FillStatus.Aborted =>
              fallback.pull.echo

            case FillStatus.Filling | FillStatus.Overflowed =>
              if st.frames.isEmpty then Pull.eval(st.signal.get) >> loop(cursor)
              else if st.headerIdFirst then
                st.frames(0) match
                  case ResponseFrame.Header(h, Some(ctx)) if validBounds(ctx.from, ctx.to, h.size) =>
                    val (patched, fCtx) = ResponseFrame.spliceId(h, ctx.from, ctx.to, id)
                    Pull.eval(onFirstFrame) >>
                      Pull.output1(ResponseFrame.Header(patched, Some(fCtx))) >>
                      loop(FollowerCursor(index = 1, splicedCtx = Some(fCtx), emittedAny = true))
                  case _ =>
                    fallback.pull.echo
              else
                // ID-last or split-ID across frame boundaries: wait once for completion so the ID
                // can be spliced over the full object without emitting an unrewritable prefix.
                Pull.eval(done.get) >> loop(cursor)
        else if cursor.index < st.frames.size then
          st.frames(cursor.index) match
            case b: ResponseFrame.Body =>
              Pull.output1(b) >> loop(cursor.copy(index = cursor.index + 1))
            case ResponseFrame.BodyEnd(e, _, meta) =>
              Pull.output1(ResponseFrame.BodyEnd(e, cursor.splicedCtx, meta)) >> Pull.done
            case _ =>
              Pull.raiseError[IO](new IOException("cached leader stream unexpected frame"))
        else
          st.status match
            case FillStatus.Filling | FillStatus.Overflowed =>
              Pull.eval(st.signal.get) >> loop(cursor)
            case FillStatus.Done(_, _) =>
              Pull.done
            case FillStatus.Aborted =>
              Pull.raiseError[IO](new IOException("cached leader stream aborted"))
      }

    loop(FollowerCursor.Initial).stream

  private def finishUncancelable(
      end: ResponseFrame.BodyEnd,
      total: Long,
      doneStatus: FillStatus.Done,
      onRemove: IO[Unit]
  ): IO[Unit] =
    IO.uncancelable { _ =>
      state
        .modify { st =>
          st.status match
            case FillStatus.Filling | FillStatus.Overflowed =>
              (
                st.copy(frames = st.frames :+ end, totalBytes = total, status = doneStatus),
                Some(st.signal)
              )
            case FillStatus.Done(_, _) | FillStatus.Aborted =>
              (st, None)
        }
        .flatMap { oldSig =>
          onRemove *> oldSig.traverse_(_.complete(()).void) *> done.complete(()).void
        }
    }

object StreamingFill:

  final case class CompletedPayload(
      bytes: Array[Byte],
      bounds: (Int, Int),
      metadata: Option[Chunk[Byte]]
  )

  private final case class SpliceInfo(
      bounds: (Int, Int),
      metadata: Option[Chunk[Byte]]
  )

  private enum FillStatus:
    case Filling
    case Overflowed
    case Done(payload: Option[CompletedPayload], spliceInfo: Option[SpliceInfo])
    case Aborted

  private enum AppendTransition:
    case Appended(oldSignal: Deferred[IO, Unit])
    case Overflowed(oldSignal: Deferred[IO, Unit])
    case Aborted(oldSignal: Deferred[IO, Unit])
    case Noop

  private final case class FillState(
      frames: Vector[ResponseFrame],
      totalBytes: Long,
      followers: Int,
      headerIdFirst: Boolean,
      status: FillStatus,
      signal: Deferred[IO, Unit]
  )

  private final case class FollowerCursor(
      index: Int,
      splicedCtx: Option[IDContext],
      emittedAny: Boolean
  )

  private object FollowerCursor:
    val Initial: FollowerCursor = FollowerCursor(index = 0, splicedCtx = None, emittedAny = false)

  def create: IO[StreamingFill] =
    for
      sig  <- Deferred[IO, Unit]
      done <- Deferred[IO, Unit]
      ref  <- Ref.of[IO, FillState](
        FillState(Vector.empty, 0L, 0, headerIdFirst = false, FillStatus.Filling, sig)
      )
    yield new StreamingFill(ref, done)

  private[lobster] def validBounds(from: Int, to: Int, size: Int): Boolean =
    from >= 0 && from <= to && to <= size

  private def hasValidHeaderId(frame: ResponseFrame, expectedId: RequestID): Boolean =
    frame match
      case ResponseFrame.Header(h, Some(ctx)) =>
        ctx.value == expectedId && validBounds(ctx.from, ctx.to, h.size)
      case _ => false

  private def validBodyEndId(idOpt: Option[IDContext], totalBytes: Long, expectedId: RequestID): Option[IDContext] =
    if totalBytes < 0 || totalBytes > Int.MaxValue then None
    else idOpt.filter(ctx => ctx.value == expectedId && validBounds(ctx.from, ctx.to, totalBytes.toInt))

  private def flattenBytes(frames: Vector[ResponseFrame], size: Int): Array[Byte] =
    val out = new Array[Byte](size)
    var pos = 0
    frames.foreach { f =>
      val c = f.bytes
      c.copyToArray(out, pos)
      pos += c.size
    }
    out
