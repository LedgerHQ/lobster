// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package response
package streams

import cats.data.NonEmptyList
import cats.effect.IO
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import lobster.scanner.AwaitTopLevel
import lobster.scanner.BytesOffset
import lobster.scanner.InObjectHasPrevKey
import lobster.scanner.InObjectSkipping
import lobster.scanner.JsonScanException
import lobster.scanner.JsonTokenReader
import lobster.scanner.NonBlockingJsonScanner
import lobster.scanner.NonBlockingJsonScanner.Acc
import lobster.scanner.NonBlockingJsonScanner.CutResult
import lobster.scanner.NonBlockingJsonScanner.ResultState
import scala.annotation.tailrec
import scala.util.control.NonFatal
import tools.jackson.core.JsonToken

/**
 * Lifecycle phase for the current JSON object in the stream.
 */
private enum StreamState:
  case Header(pending: Chunk[Byte])
  case Body
  case ErrorBody(error: ErrorContext)

private val v2Prefix = Chunk.array("{\"jsonrpc\":\"2.0\",".getBytes("UTF-8"))

// Replacing the opening brace shifts every ID offset in the object by the same amount.
private def patchV1(frame: ResponseFrame): ResponseFrame =
  def prepend(bytes: Chunk[Byte])       = if bytes.isEmpty then bytes else v2Prefix ++ bytes.drop(1)
  def shift(id: IDContext.Found)        = id.copy(from = id.from + v2Prefix.size - 1, to = id.to + v2Prefix.size - 1)
  def shiftId(id: IDContext): IDContext = id match
    case f: IDContext.Found => shift(f)
    case other              => other
  def shiftFinal(id: IDContext.Final): IDContext.Final = id match
    case f: IDContext.Found => shift(f)
    case IDContext.Absent   => IDContext.Absent
  def upstream(err: ErrorContext) = err.source == ErrorSource.Node || err.source == ErrorSource.EmptyResult
  frame match
    case ResponseFrame.Header(chunk, id)                            => ResponseFrame.Header(prepend(chunk), shiftId(id))
    case ResponseFrame.Body(chunk, id)                              => ResponseFrame.Body(chunk, shiftId(id))
    case e @ ResponseFrame.ErrorHeader(chunk, err) if upstream(err) => e.copy(chunk = prepend(chunk))
    case end: ResponseFrame.BodyEnd                                 => end.copy(id = shiftFinal(end.id))
    case end @ ResponseFrame.ErrorBodyEnd(_, _, err) if upstream(err) => end.copy(id = shiftFinal(end.id))
    case other                                                        => other

private[response] def decodeResponse(
    version: Version,
    metadata: Option[Chunk[Byte]],
    bufferLimit: ResponseBufferLimit
): Pipe[IO, Byte, ResponseFrame] =
  bytes =>
    val decoded = bytes.through(decodeWithLimit(bufferLimit))
    val patched = if version == Version.V1 then decoded.map(patchV1) else decoded
    metadata.fold(patched) { meta =>
      patched.map {
        case end: ResponseFrame.BodyEnd => end.copy(metadata = Some(meta))
        case f                          => f
      }
    }

/**
 * Reads the top-level members of a JSON-RPC response: `id` (with its byte range), `result` and `error`.
 */
private[lobster] def responseMember(
    acc: Acc,
    key: String,
    valueType: JsonToken,
    valueReader: JsonTokenReader,
    from: Int,
    to: Int
): Acc =
  import JsonToken.*
  key match
    case "id" =>
      valueType match
        case VALUE_NUMBER_INT => acc.copy(id = IDContext(RequestID.Num(valueReader.readInt), from, to))
        case VALUE_STRING     => acc.copy(id = IDContext(RequestID.Txt(valueReader.readString), from, to))
        case _                => acc
    case "result" =>
      if acc.resultState != ResultState.Absent then acc
      else if valueType == VALUE_NULL then acc.copy(resultState = ResultState.Null)
      else acc.copy(resultState = ResultState.NonNull)
    case "error" =>
      if valueType != VALUE_NULL then acc.copy(errorNonNull = true)
      else acc
    case _ => acc

/**
 * fs2 [[Pipe]] that incrementally scans a raw byte stream and emits [[ResponseFrame]]s.
 */
private[response] def decode: Pipe[IO, Byte, ResponseFrame] = decodeWithLimit(ResponseBufferLimit.default)

private def decodeWithLimit(bufferLimit: ResponseBufferLimit): Pipe[IO, Byte, ResponseFrame] = input =>
  // A mutable ScanSession belongs to one consumption, even when the same stream is replayed.
  Stream.suspend(decodeOnce(input, bufferLimit))

private def decodeOnce(input: Stream[IO, Byte], bufferLimit: ResponseBufferLimit): Stream[IO, ResponseFrame] =
  def isHeaderPassed(acc: Acc): Boolean = acc.resultState == ResultState.NonNull

  // Determines the ID state for a mid-object Header/Body frame:
  //   - Found: `"id"` is already parsed.
  //   - Absent: strictly inside another member (nested object/array or non-`"id"` scalar value).
  //   - Pending: at a top-level boundary or actively parsing `"id"`.
  def idContextOf(cont: CutResult.Continue): IDContext =
    cont.acc.id match
      case found: IDContext.Found => found
      case IDContext.Absent       =>
        cont.scanState match
          case InObjectSkipping                                                                  => IDContext.Absent
          case InObjectHasPrevKey if !cont.previousKey.isDefined || cont.previousKey.get != "id" =>
            IDContext.Absent
          case _ => IDContext.Pending

  // The parser emits a string value only at its closing quote. A `result` whose value starts with
  // a quote is a non-null string already, so its Header can go before the end of the string:
  // a large string result (contract code, base64 account data) is streamed, not held.
  def isStringResultStarted(cont: CutResult.Continue, obj: Chunk[Byte]): Boolean =
    val keyAt = (cont.previousKeyStartOffset - cont.objectStartParserOffset).toInt
    if cont.acc.resultState != ResultState.Absent ||
      !cont.previousKey.isDefined || cont.previousKey.get != "result" || keyAt < 0
    then false
    else
      val slice                                               = obj.toArraySlice
      val arr                                                 = slice.values
      val end                                                 = slice.offset + slice.length
      @tailrec def scan(i: Int, afterColon: Boolean): Boolean =
        if i >= end then false
        else
          val b = arr(i)
          if !afterColon then scan(i + 1, b == ':')
          else if b == ' ' || b == '\n' || b == '\r' || b == '\t' then scan(i + 1, afterColon = true)
          else b == '"'
      scan(slice.offset + keyAt, afterColon = false)

  val session      = NonBlockingJsonScanner.ScanSession(responseMember)
  val initialState = session.initialState

  // Continuation into the next chunk: only the chunk-relative objectStartAt is reset.
  // Parser-lifetime offsets (previousKeyStartOffset, objectStartParserOffset) are preserved.
  def resetChunkOffset(c: CutResult.Continue): CutResult.Continue =
    CutResult.Continue(
      c.scanState,
      c.acc,
      c.depthToSkip,
      c.previousKey,
      c.previousKeyStartOffset,
      BytesOffset.zero,
      c.objectStartParserOffset
    )

  def go(
      stream: Stream[IO, Byte],
      phase: StreamState,
      state: CutResult.Continue
  ): Pull[IO, ResponseFrame, Unit] =
    stream.pull.uncons.flatMap {
      case Some((head, tail)) =>
        val chunkSlice = head.toArraySlice
        session.feeder.feedInput(chunkSlice.values, chunkSlice.offset, chunkSlice.offset + chunkSlice.length)

        /**
         * Extracts and emits all complete JSON objects from the current chunk, advancing
         * `scannerStartAt`. Frames produced from the same input chunk are emitted together in a
         * single `Chunk[ResponseFrame]` so downstream stages (`streams.encode`) can coalesce
         * small frames into a single write syscall without delaying streaming of large chunks.
         */
        def emit(out: Vector[ResponseFrame]): Pull[IO, ResponseFrame, Unit] =
          if out.isEmpty then Pull.done
          else if out.size == 1 then Pull.output1(out.head)
          else Pull.output(Chunk.from(out))

        def emitAnd(out: Vector[ResponseFrame], last: ResponseFrame): Pull[IO, ResponseFrame, Unit] =
          if out.isEmpty then Pull.output1(last)
          else Pull.output(Chunk.from(out :+ last))

        @tailrec
        def scanChunk(
            scannerStartAt: BytesOffset,
            phase: StreamState,
            state: CutResult.Continue,
            out: Vector[ResponseFrame]
        ): Pull[IO, ResponseFrame, Unit] =
          val cut: CutResult | Throwable =
            try session.computeCut(state)
            catch case NonFatal(e) => e
          (phase, cut) match
            case (_, e: Throwable) =>
              emit(out) >> Pull.raiseError[IO](e)

            case (_, CutResult.Error(e)) =>
              val previewBytes = head.take(256).toArray
              val preview      = new String(previewBytes, "UTF-8")
              emit(out) >> Pull.raiseError[IO](
                JsonScanException(
                  s"${e.getMessage} | upstream body prefix (first ${previewBytes.length}B): $preview"
                )
              )

            case (_, CutResult.TopLevelArray(at)) =>
              scanChunk(scannerStartAt + at, StreamState.Header(Chunk.empty), initialState, out)

            // Chunk exhausted between objects — reset phase for the next object
            case (_, cont: CutResult.Continue) if cont.scanState == AwaitTopLevel =>
              emit(out) >> go(tail, StreamState.Header(Chunk.empty), cont)

            // Chunk exhausted mid-object, already in body-streaming mode — flush remaining bytes
            case (StreamState.Body, cont: CutResult.Continue) =>
              val remaining = head.drop((scannerStartAt + cont.objectStartAt).toInt)
              emitAnd(out, ResponseFrame.Body(remaining, idContextOf(cont))) >>
                go(tail, StreamState.Body, resetChunkOffset(cont))

            case (errBody @ StreamState.ErrorBody(prevErr), cont: CutResult.Continue) =>
              val remaining               = head.drop((scannerStartAt + cont.objectStartAt).toInt)
              val (currentErr, nextPhase) =
                if (cont.acc.errorCode eq prevErr.code) && (cont.acc.errorMessage eq prevErr.message) then
                  (prevErr, errBody)
                else
                  val updated = ErrorContext(ErrorSource.Node, cont.acc.errorCode, cont.acc.errorMessage)
                  (updated, StreamState.ErrorBody(updated))
              emitAnd(out, ResponseFrame.ErrorBody(remaining, currentErr)) >>
                go(tail, nextPhase, resetChunkOffset(cont))

            // Chunk exhausted mid-object, header just passed — transition to Body and flush
            case (StreamState.Header(pending), cont: CutResult.Continue) =>
              val remaining = head.drop((scannerStartAt + cont.objectStartAt).toInt)
              val overLimit = pending.size.toLong + remaining.size > bufferLimit.bytes
              val header    = pending ++ remaining
              if isHeaderPassed(cont.acc) || isStringResultStarted(cont, header) then
                emitAnd(out, ResponseFrame.Header(header, idContextOf(cont))) >>
                  go(tail, StreamState.Body, resetChunkOffset(cont))
              // error.data can precede code. Stream it once the prefix no longer fits;
              // ErrorBodyEnd still carries the final code and message.
              else if cont.acc.errorNonNull && (cont.acc.errorCode.isDefined || overLimit) then
                val err = ErrorContext(ErrorSource.Node, cont.acc.errorCode, cont.acc.errorMessage)
                emitAnd(out, ResponseFrame.ErrorHeader(header, err)) >>
                  go(tail, StreamState.ErrorBody(err), resetChunkOffset(cont))
              else if overLimit then
                emit(out) >> Pull.raiseError[IO](
                  JsonScanException(
                    s"unclassified response header exceeded maxResponseBufferBytes=${bufferLimit.bytes}"
                  )
                )
              else emit(out) >> go(tail, StreamState.Header(header), resetChunkOffset(cont))

            // Object complete, in body-streaming mode — emit BodyEnd / ErrorBodyEnd with final slice
            case (StreamState.Body, CutResult.Done(objectStartAt, objectEndAt, acc)) =>
              val slice = head.drop((scannerStartAt + objectStartAt).toInt).take(objectStartAt.until(objectEndAt))
              scanChunk(
                scannerStartAt + objectEndAt,
                StreamState.Header(Chunk.empty),
                initialState,
                out :+ ResponseFrame.BodyEnd(slice, acc.id)
              )

            case (StreamState.ErrorBody(prevErr), CutResult.Done(objectStartAt, objectEndAt, acc)) =>
              val slice    = head.drop((scannerStartAt + objectStartAt).toInt).take(objectStartAt.until(objectEndAt))
              val finalErr =
                if (acc.errorCode eq prevErr.code) && (acc.errorMessage eq prevErr.message) then prevErr
                else ErrorContext(ErrorSource.Node, acc.errorCode, acc.errorMessage)
              scanChunk(
                scannerStartAt + objectEndAt,
                StreamState.Header(Chunk.empty),
                initialState,
                out :+ ResponseFrame.ErrorBodyEnd(slice, acc.id, finalErr)
              )

            // Object complete, header mode — emit Header + BodyEnd (or ErrorHeader + ErrorBodyEnd).
            // BodyEnd always carries at least the closing `}` so that wireBytes can inject
            // metadata uniformly without needing to know whether the response fit in one chunk.
            case (StreamState.Header(pending), CutResult.Done(objectStartAt, objectEndAt, acc)) =>
              val slice = head.drop((scannerStartAt + objectStartAt).toInt).take(objectStartAt.until(objectEndAt))
              if isHeaderPassed(acc) then
                // Include an ID completed in this slice even if an earlier chunk only held "{".
                val headerChunk         = pending ++ slice.dropRight(1)
                val bodyEndChunk        = slice.takeRight(1)
                val headerId: IDContext = acc.id match
                  case ctx: IDContext.Found if ctx.to <= headerChunk.size => ctx
                  case _                                                  => IDContext.Pending
                scanChunk(
                  scannerStartAt + objectEndAt,
                  StreamState.Header(Chunk.empty),
                  initialState,
                  out :+ ResponseFrame.Header(headerChunk, headerId) :+
                    ResponseFrame.BodyEnd(bodyEndChunk, acc.id)
                )
              else if acc.resultState == ResultState.Null || acc.errorNonNull then
                val source                      = if acc.errorNonNull then ErrorSource.Node else ErrorSource.EmptyResult
                val err                         = ErrorContext(source, acc.errorCode, acc.errorMessage)
                val (headerChunk, bodyEndChunk) =
                  if pending.isEmpty then (slice.dropRight(1), slice.takeRight(1)) else (pending, slice)
                scanChunk(
                  scannerStartAt + objectEndAt,
                  StreamState.Header(Chunk.empty),
                  initialState,
                  out :+ ResponseFrame.ErrorHeader(headerChunk, err) :+ ResponseFrame.ErrorBodyEnd(
                    bodyEndChunk,
                    acc.id,
                    err
                  )
                )
              else
                val id = acc.id match
                  case ctx: IDContext.Found => ctx.value
                  case IDContext.Absent     => RequestID.Num(0)
                val frame = ResponseFrame.lobsterErrorResponse(
                  id,
                  JrpcErrors.internalError("invalid wire response: no result and/or no error")
                )
                scanChunk(scannerStartAt + objectEndAt, StreamState.Header(Chunk.empty), initialState, out :+ frame)

        scanChunk(BytesOffset.zero, phase, state, Vector.empty)

      case None =>
        if state.scanState == AwaitTopLevel
        then Pull.eval(IO.delay(session.finish()))
        else Pull.raiseError(JsonScanException("invalid wire response stream: finished mid-object"))
    }

  go(input, StreamState.Header(Chunk.empty), initialState).stream

/**
 * Recovers from an error of a response stream only between two response objects.
 *
 * Inside an object, the bytes already sent cannot be completed into valid JSON, so the error goes
 * on: the HTTP connection is cut, and the client sees a network error that it can retry, instead
 * of invalid JSON (a node that reboots in the middle of a response). Between objects, `recover`
 * gets the error and the remaining request IDs in request order, including repeats.
 */
private[response] def recoverBetweenObjects(request: RequestBody)(
    recover: (Throwable, List[RequestID]) => Stream[IO, ResponseFrame]
): Pipe[IO, ResponseFrame, ResponseFrame] =
  import ResponseStream.Phase
  def pending(answered: List[IDContext.Final]): List[RequestID] =
    request.toList.map(_.id).diff(answered.collect { case ctx: IDContext.Found => ctx.value })

  def go(s: Stream[IO, ResponseFrame], phase: Phase, answered: List[IDContext.Final]): Pull[IO, ResponseFrame, Unit] =
    s.pull.uncons.attempt.flatMap {
      case Right(Some((frames, rest))) =>
        phase.advance(frames) match
          case Phase.Invalid => Pull.raiseError[IO](ResponseStream.invalid)
          case next          =>
            val ids = frames.foldLeft(answered) {
              case (acc, ResponseFrame.BodyEnd(_, ctx, _))      => ctx :: acc
              case (acc, ResponseFrame.ErrorBodyEnd(_, ctx, _)) => ctx :: acc
              case (acc, _)                                     => acc
            }
            Pull.output(frames) >> go(rest, next, ids)
      case Right(None) if phase != Phase.Idle => Pull.raiseError[IO](ResponseStream.truncated)
      // A null-ID reply can report a batch-wide error. Preserve it without guessing its target.
      case Right(None) if answered.contains(IDContext.Absent) => Pull.done
      case Right(None)                                        =>
        pending(answered) match
          case Nil     => Pull.done
          case missing => recover(ResponseStream.incomplete, missing).pull.echo
      case Left(e) if phase != Phase.Idle => Pull.raiseError[IO](e)
      case Left(e)                        => recover(e, pending(answered)).pull.echo
    }

  frames => go(frames, Phase.Idle, Nil).stream

private val open         = Chunk.array("[".getBytes("UTF-8"))
private val comma        = Chunk.array(",".getBytes("UTF-8"))
private val close        = Chunk.array("]".getBytes("UTF-8"))
private val emptyArray   = Chunk.array("[]".getBytes("UTF-8"))
private val closingBrace = Chunk.array("}".getBytes("UTF-8"))

/**
 * Serialises a [[ResponseFrame]] to the bytes that go on the wire.
 *
 * For [[ResponseFrame.BodyEnd]] frames that carry a [[ResponseFrame.BodyEnd.metadata]] payload the
 * closing `}` is stripped, the metadata bytes are appended, and the object is re-closed. All other
 * frames are emitted verbatim via [[ResponseFrame.bytes]].
 */
private def wireBytes(frame: ResponseFrame): Chunk[Byte] = frame match
  case ResponseFrame.BodyEnd(chunk, _, Some(meta)) => chunk.dropRight(1) ++ meta ++ closingBrace
  case f                                           => f.bytes

/**
 * fs2 [[Pipe]] that encodes a [[ResponseFrame]] stream into a raw byte stream.
 *
 * Frames that arrive in the same chunk are coalesced into a single `Chunk[Byte]` to minimise
 * downstream write syscalls while keeping streaming chunks untouched.
 *
 * For [[Shape.Multiple]] the output is a JSON array — commas separate objects, never appearing
 * before the first one or after the last. Object boundaries are [[ResponseFrame.BodyEnd]] and
 * [[ResponseFrame.ErrorBodyEnd]]; a comma is emitted before any frame that follows one of those.
 */
private[response] def encode(shape: Shape): Pipe[IO, ResponseFrame, Chunk[Byte]] =

  def concatReversed(parts: List[Chunk[Byte]]): Chunk[Byte] = parts match
    case Nil         => Chunk.empty
    case only :: Nil => only
    case many        => Chunk.concat(many.reverse)

  @tailrec
  def collectSingle(chunk: Chunk[ResponseFrame], idx: Int, parts: List[Chunk[Byte]]): Chunk[Byte] =
    if idx >= chunk.size then concatReversed(parts)
    else
      val bytes = wireBytes(chunk(idx))
      collectSingle(chunk, idx + 1, if bytes.nonEmpty then bytes :: parts else parts)

  @tailrec
  def collectMultiple(
      chunk: Chunk[ResponseFrame],
      idx: Int,
      pendingComma: Boolean,
      parts: List[Chunk[Byte]]
  ): (Chunk[Byte], Boolean) =
    if idx >= chunk.size then (concatReversed(parts), pendingComma)
    else
      val frame       = chunk(idx)
      val withComma   = if pendingComma then comma :: parts else parts
      val bytes       = wireBytes(frame)
      val nextParts   = if bytes.nonEmpty then bytes :: withComma else withComma
      val nextPending = frame match
        case _: ResponseFrame.BodyEnd | _: ResponseFrame.ErrorBodyEnd => true
        case _                                                        => false
      collectMultiple(chunk, idx + 1, nextPending, nextParts)

  shape match
    case Shape.Single =>
      frames =>
        frames.chunks
          .collect:
            case chunk if chunk.nonEmpty =>
              if chunk.size == 1 then wireBytes(chunk(0))
              else collectSingle(chunk, 0, Nil)
          .filter(_.nonEmpty)

    case Shape.Multiple =>
      def go(s: Stream[IO, ResponseFrame], opened: Boolean, pendingComma: Boolean): Pull[IO, Chunk[Byte], Unit] =
        s.pull.uncons.flatMap:
          case Some((chunk, rest)) if chunk.isEmpty =>
            go(rest, opened, pendingComma)
          case Some((chunk, rest)) =>
            val initial            = if opened then Nil else open :: Nil
            val (encoded, pending) = collectMultiple(chunk, 0, pendingComma, initial)
            val out                = if encoded.nonEmpty then Pull.output1(encoded) else Pull.done
            out >> go(rest, opened = true, pending)
          case None =>
            Pull.output1(if opened then close else emptyArray)

      frames => go(frames, opened = false, pendingComma = false).stream

extension [F[_], A](stream: Stream[F, A])
  /**
   * Groups contiguous elements matching `p` into `Right(chunk)` while forwarding non-matching
   * elements immediately as `Left(a)` without buffering.
   *
   * Unlike `fs2.Stream#groupAdjacentBy`, runs where `p` is `false` are never accumulated in memory,
   * so large streaming payloads pass through without extra buffering.
   */
  def groupAdjacentWhen(p: A => Boolean): Stream[F, Either[A, Chunk[A]]] =
    groupAdjacentWhenLimit(Int.MaxValue)(p)

  /**
   * Like [[groupAdjacentWhen]], but bounds each emitted `Right(chunk)` to at most `limit` elements.
   */
  def groupAdjacentWhenLimit(limit: Int)(p: A => Boolean): Stream[F, Either[A, Chunk[A]]] =
    groupAdjacentRight(stream.map(a => Either.cond(p(a), a, a)), limit).flatMap {
      case Left(pass)   => Stream.chunk(pass.map(Left(_)))
      case Right(group) => Stream.emit(Right(Chunk.from(group.toList)))
    }

// Only right values cross chunk boundaries. Emit each contiguous left slice immediately.
private[response] def groupAdjacentRight[F[_], L, R](
    stream: Stream[F, Either[L, R]],
    limit: Int = Int.MaxValue
): Stream[F, Either[Chunk[L], NonEmptyList[R]]] =
  require(limit > 0, s"limit must be positive, got $limit")
  type Output = Either[Chunk[L], NonEmptyList[R]]
  def flush(pending: List[R]): Pull[F, Output, Unit] =
    NonEmptyList.fromList(pending.reverse) match
      case None         => Pull.done
      case Some(values) => Pull.output1(Right(values))

  def loop(s: Stream[F, Either[L, R]], pending: List[R], room: Int): Pull[F, Output, Unit] =
    s.pull.uncons.flatMap:
      case None                => flush(pending)
      case Some((chunk, tail)) =>
        def emit(rest: Chunk[Either[L, R]], acc: List[R], remaining: Int): Pull[F, Output, Unit] =
          if rest.isEmpty then loop(tail, acc, remaining)
          else if rest(0).isLeft then
            val (pass, more) = rest.splitAt(rest.indexWhere(_.isRight).getOrElse(rest.size))
            flush(acc) >> Pull.output1(Left(pass.collect { case Left(value) => value })) >> emit(more, Nil, limit)
          else
            val prefix      = rest.take(remaining)
            val (run, more) = rest.splitAt(prefix.indexWhere(_.isLeft).getOrElse(prefix.size))
            val next        = run.foldLeft(acc)((values, item) => item.fold(_ => values, _ :: values))
            if run.size == remaining || more.nonEmpty then flush(next) >> emit(more, Nil, limit)
            else loop(tail, next, remaining - run.size)
        emit(chunk, pending, room)
  loop(stream, Nil, limit).stream
