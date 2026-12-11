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
 * Varnish-style *stream-while-fetch* (`ObjIterate` + `ObjWaitExtend`) buffer for a single
 * in-flight cache fill.
 *
 * The leader appends cacheable frames (`Header`, `Body`, `BodyEnd`) as they stream from upstream,
 * rotating a `Deferred[IO, Unit]` signal on every state change. Concurrent followers arriving at
 * any point from `t = 0` until `BodyEnd` read already-buffered frames immediately at their own
 * independent cursor (splicing their `RequestID` into `Header` or `BodyEnd`, zero-copy on `Body`)
 * and await `signal` only when caught up to the leader:
 *   - Zero `TTFB -> BodyEnd` dead window.
 *   - Zero bounded-channel overflow or slow-follower truncation.
 *   - Zero leader backpressure from slow followers.
 *   - Single shared buffer in memory regardless of follower count.
 */
final class StreamingFill private (private val state: Ref[IO, StreamingFill.FillState]):

  import StreamingFill.*

  def addFollower: IO[Boolean] =
    state.modify { st =>
      st.status match
        case FillStatus.Filling => (st.copy(followers = st.followers + 1), true)
        case _                  => (st, false)
    }

  def removeFollower: IO[Unit] =
    state.update(st => st.copy(followers = math.max(0, st.followers - 1)))

  /**
   * True only before the first frame arrives and when no followers have attached. Once TTFB
   * arrives or a follower joins, the leader's upstream fiber stays detached so a leader disconnect
   * does not truncate live followers or abort cache population.
   */
  def shouldCancelOnLeaderLeave: IO[Boolean] =
    state.get.map(st => st.status == FillStatus.Filling && st.frames.isEmpty && st.followers == 0)

  /**
   * Appends a `Header` or `Body` frame if within `maxBytes`, waking waiting followers.
   * If `maxBytes` would be exceeded, transitions to `Aborted`, drops buffered frames, and returns
   * `false` (after running `onAbort`).
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L378 Varnish ObjExtend]]
   */
  def append(frame: ResponseFrame, maxBytes: Long)(onAbort: IO[Unit]): IO[Boolean] =
    Deferred[IO, Unit].flatMap { nextSig =>
      state
        .modify { st =>
          if st.status != FillStatus.Filling then (st, (None, false))
          else
            val nextBytes = st.totalBytes + frame.byteSize
            if nextBytes > maxBytes then
              (st.copy(frames = Vector.empty, totalBytes = 0L, status = FillStatus.Aborted), (Some(st.signal), false))
            else
              (
                st.copy(frames = st.frames :+ frame, totalBytes = nextBytes, signal = nextSig),
                (Some(st.signal), true)
              )
        }
        .flatMap { (oldSig, appended) =>
          val cleanup = if appended then IO.unit else onAbort
          cleanup *> oldSig.traverse_(_.complete(()).void).as(appended)
        }
    }

  /**
   * Finalizes the fill on `BodyEnd`: flattens bytes once, runs `onComplete(flatBytes)` (typically
   * `cache.put`) *before* transitioning to `Done` and running `onRemove` (removing from `inFlight`),
   * so there is zero race window between streaming and cached reads.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L378 Varnish ObjExtend (final)]]
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L494 Varnish ObjSetState]]
   */
  def complete(end: ResponseFrame.BodyEnd, maxBytes: Long)(
      onComplete: Array[Byte] => IO[Unit],
      onRemove: IO[Unit]
  ): IO[Unit] =
    state.get.flatMap { snap =>
      if snap.status != FillStatus.Filling then IO.unit
      else
        val total = snap.totalBytes + end.byteSize
        if total > maxBytes then abort(onRemove)
        else
          val allFrames = snap.frames :+ end
          val flat      = flattenBytes(allFrames, total.toInt)
          val payload   = end.id.map(ctx => CompletedPayload(flat, (ctx.from, ctx.to), end.metadata))
          onComplete(flat) *>
            state
              .modify { st =>
                if st.status != FillStatus.Filling then (st, None)
                else
                  (
                    st.copy(frames = st.frames :+ end, totalBytes = total, status = FillStatus.Done(payload)),
                    Some(st.signal)
                  )
              }
              .flatMap { oldSig =>
                onRemove *> oldSig.traverse_(_.complete(()).void)
              }
    }

  /**
   * Idempotently aborts an incomplete fill and wakes all waiting followers.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L494 Varnish ObjSetState (BOS_FAILED)]]
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_hash.c#L1090 Varnish HSH_Kill]]
   */
  def abort(onRemove: IO[Unit]): IO[Unit] =
    state
      .modify { st =>
        if st.status != FillStatus.Filling then (st, None)
        else (st.copy(frames = Vector.empty, totalBytes = 0L, status = FillStatus.Aborted), Some(st.signal))
      }
      .flatMap { oldSig =>
        onRemove *> oldSig.traverse_(_.complete(()).void)
      }

  /**
   * Streams frames to a follower at an independent cursor, splicing `id` into `Header` or
   * `BodyEnd`. If the fill aborts before any frame is emitted, seamlessly runs `fallback`.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L173 Varnish ObjIterate]]
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_obj.c#L421 Varnish ObjWaitExtend]]
   */
  def follow(
      id: RequestID,
      onFirstFrame: IO[Unit],
      fallback: => Stream[IO, ResponseFrame]
  ): Stream[IO, ResponseFrame] =
    def loop(cursor: FollowerCursor): Pull[IO, ResponseFrame, Unit] =
      Pull.eval(state.get).flatMap { st =>
        if cursor.index < st.frames.size then
          st.status match
            case FillStatus.Done(Some(payload)) if !cursor.emittedAny =>
              // Fast-path when the entire response is already buffered: avoids frame-by-frame
              // splicing and handles rare IDs split across frame boundaries cleanly.
              val frames = ResponseFrame.withId(payload.bytes, payload.bounds, id, payload.metadata)
              Pull.eval(onFirstFrame) >> Pull.output(frames) >> Pull.done
            case _ =>
              spliceFrame(st.frames(cursor.index), id, cursor) match
                case SpliceResult.Emit(out, nextCursor, isLast) =>
                  val record = if !cursor.emittedAny then Pull.eval(onFirstFrame) else Pull.done
                  val next   = if isLast then Pull.done else loop(nextCursor)
                  record >> Pull.output1(out) >> next
                case SpliceResult.Failed =>
                  if !cursor.emittedAny then fallback.pull.echo
                  else Pull.raiseError[IO](new IOException("cached leader stream id splice failed"))
        else
          st.status match
            case FillStatus.Filling =>
              Pull.eval(st.signal.get) >> loop(cursor)
            case FillStatus.Done(_) =>
              Pull.done
            case FillStatus.Aborted =>
              if !cursor.emittedAny then fallback.pull.echo
              else Pull.raiseError[IO](new IOException("cached leader stream aborted"))
      }

    Stream
      .bracket(IO.unit)(_ => removeFollower)
      .flatMap(_ => loop(FollowerCursor.Initial).stream)

object StreamingFill:

  final case class CompletedPayload(
      bytes: Array[Byte],
      bounds: (Int, Int),
      metadata: Option[Chunk[Byte]]
  )

  private enum FillStatus:
    case Filling
    case Done(payload: Option[CompletedPayload])
    case Aborted

  private final case class FillState(
      frames: Vector[ResponseFrame],
      totalBytes: Long,
      followers: Int,
      status: FillStatus,
      signal: Deferred[IO, Unit]
  )

  private final case class FollowerCursor(
      index: Int,
      offset: Int,
      headerSpliced: Boolean,
      splicedCtx: Option[IDContext],
      emittedAny: Boolean
  )

  private object FollowerCursor:
    val Initial: FollowerCursor = FollowerCursor(0, 0, headerSpliced = false, splicedCtx = None, emittedAny = false)

  private enum SpliceResult:
    case Emit(frame: ResponseFrame, next: FollowerCursor, isLast: Boolean)
    case Failed

  def create: IO[StreamingFill] =
    for
      sig <- Deferred[IO, Unit]
      ref <- Ref.of[IO, FillState](FillState(Vector.empty, 0L, 0, FillStatus.Filling, sig))
    yield new StreamingFill(ref)

  private def spliceFrame(frame: ResponseFrame, id: RequestID, cursor: FollowerCursor): SpliceResult =
    frame match
      case ResponseFrame.Header(h, Some(ctx)) if ctx.from >= 0 && ctx.to <= h.size =>
        val (patched, fCtx) = ResponseFrame.spliceId(h, ctx.from, ctx.to, id)
        SpliceResult.Emit(
          ResponseFrame.Header(patched, Some(fCtx)),
          FollowerCursor(cursor.index + 1, h.size, headerSpliced = true, Some(fCtx), emittedAny = true),
          isLast = false
        )

      case h: ResponseFrame.Header =>
        SpliceResult.Emit(
          h,
          FollowerCursor(cursor.index + 1, h.chunk.size, headerSpliced = false, None, emittedAny = true),
          isLast = false
        )

      case b: ResponseFrame.Body =>
        SpliceResult.Emit(
          b,
          cursor.copy(index = cursor.index + 1, offset = cursor.offset + b.chunk.size, emittedAny = true),
          isLast = false
        )

      case ResponseFrame.BodyEnd(e, idOpt, meta) =>
        if cursor.headerSpliced then
          SpliceResult.Emit(
            ResponseFrame.BodyEnd(e, cursor.splicedCtx, meta),
            cursor.copy(index = cursor.index + 1, offset = cursor.offset + e.size, emittedAny = true),
            isLast = true
          )
        else
          idOpt match
            case Some(ctx) =>
              val localFrom = ctx.from - cursor.offset
              val localTo   = ctx.to - cursor.offset
              if localFrom >= 0 && localTo <= e.size then
                val (patched, localCtx) = ResponseFrame.spliceId(e, localFrom, localTo, id)
                val fullCtx             = IDContext(id, ctx.from, ctx.from + (localCtx.to - localCtx.from))
                SpliceResult.Emit(
                  ResponseFrame.BodyEnd(patched, Some(fullCtx), meta),
                  cursor.copy(index = cursor.index + 1, offset = cursor.offset + e.size, emittedAny = true),
                  isLast = true
                )
              else SpliceResult.Failed
            case None => SpliceResult.Failed

      case _ => SpliceResult.Failed

  private def flattenBytes(frames: Vector[ResponseFrame], size: Int): Array[Byte] =
    val out = new Array[Byte](size)
    var pos = 0
    frames.foreach { f =>
      val c = f.bytes
      c.copyToArray(out, pos)
      pos += c.size
    }
    out
