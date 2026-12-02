// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package streams

import cats.effect.IO
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import lobster.scanner.AwaitTopLevel
import lobster.scanner.BytesOffset
import lobster.scanner.JsonScanException
import lobster.scanner.JsonTokenReader
import lobster.scanner.NonBlockingJsonScanner
import lobster.scanner.NonBlockingJsonScanner.Acc
import lobster.scanner.NonBlockingJsonScanner.CutResult
import scala.annotation.tailrec
import tools.jackson.core.JsonToken

/**
 * Lifecycle phase for the current JSON object in the stream.
 */
private enum StreamState:
  case Header(pending: Chunk[Byte])
  case Body
  case ErrorBody(error: ErrorContext)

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
        case VALUE_NUMBER_INT => acc.copy(id = Some(IDContext(RequestID.Num(valueReader.readInt), from, to)))
        case VALUE_STRING     => acc.copy(id = Some(IDContext(RequestID.Txt(valueReader.readString), from, to)))
        case _                => acc
    case "result" =>
      if acc.resultNonNull.isDefined then acc
      else if valueType == VALUE_NULL then acc.copy(resultNonNull = Some(false))
      else acc.copy(resultNonNull = Some(true))
    case "error" =>
      if valueType != VALUE_NULL then acc.copy(errorNonNull = true)
      else acc
    case _ => acc

/**
 * fs2 [[Pipe]] that incrementally scans a raw byte stream and emits [[ResponseFrame]]s.
 */
def decode: Pipe[IO, Byte, ResponseFrame] =

  def isHeaderPassed(acc: Acc): Boolean = acc.resultNonNull.contains(true)

  def isErrorHeaderPassed(acc: Acc): Boolean = acc.errorNonNull && acc.errorCode.isDefined

  // The parser emits a string value only at its closing quote. A `result` whose value starts with
  // a quote is a non-null string already, so its Header can go before the end of the string:
  // a large string result (contract code, base64 account data) is streamed, not held.
  def isStringResultStarted(cont: CutResult.Continue, obj: Chunk[Byte]): Boolean =
    @tailrec def valueStart(i: Int, afterColon: Boolean): Option[Byte] =
      if i >= obj.size then None
      else
        val b = obj(i)
        if !afterColon then valueStart(i + 1, b == ':')
        else if b == ' ' || b == '\n' || b == '\r' || b == '\t' then valueStart(i + 1, afterColon = true)
        else Some(b)
    val keyAt = (cont.previousKeyStartOffset - cont.objectStartParserOffset).toInt
    cont.acc.resultNonNull.isEmpty && cont.previousKey.isDefined && cont.previousKey.get == "result" &&
    keyAt >= 0 && valueStart(keyAt, afterColon = false).contains('"'.toByte)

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
         * `scannerStartAt`.
         */
        def scanChunk(
            scannerStartAt: BytesOffset,
            phase: StreamState,
            state: CutResult.Continue
        ): Pull[IO, ResponseFrame, Unit] =
          (phase, session.computeCut(state)) match

            case (_, CutResult.Error(e)) =>
              val previewBytes = head.take(256).toArray
              val preview      = new String(previewBytes, "UTF-8")
              Pull.raiseError[IO](
                JsonScanException(
                  s"${e.getMessage} | upstream body prefix (first ${previewBytes.length}B): $preview"
                )
              )

            case (_, CutResult.TopLevelArray(at)) =>
              scanChunk(scannerStartAt + at, StreamState.Header(Chunk.empty), initialState)

            // Chunk exhausted between objects — reset phase for the next object
            case (_, cont: CutResult.Continue) if cont.scanState == AwaitTopLevel =>
              go(tail, StreamState.Header(Chunk.empty), cont)

            // Chunk exhausted mid-object, already in body-streaming mode — flush remaining bytes
            case (StreamState.Body, cont: CutResult.Continue) =>
              val remaining = head.drop((scannerStartAt + cont.objectStartAt).toInt)
              Pull.output1(ResponseFrame.Body(remaining)) >>
                go(tail, StreamState.Body, resetChunkOffset(cont))

            case (errBody @ StreamState.ErrorBody(prevErr), cont: CutResult.Continue) =>
              val remaining               = head.drop((scannerStartAt + cont.objectStartAt).toInt)
              val (currentErr, nextPhase) =
                if (cont.acc.errorCode eq prevErr.code) && (cont.acc.errorMessage eq prevErr.message) then
                  (prevErr, errBody)
                else
                  val updated = ErrorContext(ErrorSource.Node, cont.acc.errorCode, cont.acc.errorMessage)
                  (updated, StreamState.ErrorBody(updated))
              Pull.output1(ResponseFrame.ErrorBody(remaining, currentErr)) >>
                go(tail, nextPhase, resetChunkOffset(cont))

            // Chunk exhausted mid-object, header just passed — transition to Body and flush
            case (StreamState.Header(pending), cont: CutResult.Continue) =>
              val remaining = head.drop((scannerStartAt + cont.objectStartAt).toInt)
              if isHeaderPassed(cont.acc) || isStringResultStarted(cont, pending ++ remaining) then
                Pull.output1(ResponseFrame.Header(pending ++ remaining)) >>
                  go(tail, StreamState.Body, resetChunkOffset(cont))
              else if isErrorHeaderPassed(cont.acc) then
                val err = ErrorContext(ErrorSource.Node, cont.acc.errorCode, cont.acc.errorMessage)
                Pull.output1(ResponseFrame.ErrorHeader(pending ++ remaining, err)) >>
                  go(tail, StreamState.ErrorBody(err), resetChunkOffset(cont))
              else go(tail, StreamState.Header(pending ++ remaining), resetChunkOffset(cont))

            // Object complete, in body-streaming mode — emit BodyEnd / ErrorBodyEnd with final slice
            case (StreamState.Body, CutResult.Done(objectStartAt, objectEndAt, acc)) =>
              val slice = head.drop((scannerStartAt + objectStartAt).toInt).take(objectStartAt.until(objectEndAt))
              Pull.output1(ResponseFrame.BodyEnd(slice, acc.id)) >>
                scanChunk(scannerStartAt + objectEndAt, StreamState.Header(Chunk.empty), initialState)

            case (StreamState.ErrorBody(prevErr), CutResult.Done(objectStartAt, objectEndAt, acc)) =>
              val slice    = head.drop((scannerStartAt + objectStartAt).toInt).take(objectStartAt.until(objectEndAt))
              val finalErr =
                if (acc.errorCode eq prevErr.code) && (acc.errorMessage eq prevErr.message) then prevErr
                else ErrorContext(ErrorSource.Node, acc.errorCode, acc.errorMessage)
              Pull.output1(ResponseFrame.ErrorBodyEnd(slice, acc.id, finalErr)) >>
                scanChunk(scannerStartAt + objectEndAt, StreamState.Header(Chunk.empty), initialState)

            // Object complete, header mode — emit Header + BodyEnd (or ErrorHeader + ErrorBodyEnd).
            // BodyEnd always carries at least the closing `}` so that wireBytes can inject
            // metadata uniformly without needing to know whether the response fit in one chunk.
            case (StreamState.Header(pending), CutResult.Done(objectStartAt, objectEndAt, acc)) =>
              val slice = head.drop((scannerStartAt + objectStartAt).toInt).take(objectStartAt.until(objectEndAt))
              if isHeaderPassed(acc) then
                val (headerChunk, bodyEndChunk) =
                  if pending.isEmpty then (slice.dropRight(1), slice.takeRight(1)) else (pending, slice)
                Pull.output1(ResponseFrame.Header(headerChunk)) >>
                  Pull.output1(ResponseFrame.BodyEnd(bodyEndChunk, acc.id)) >>
                  scanChunk(scannerStartAt + objectEndAt, StreamState.Header(Chunk.empty), initialState)
              else if acc.resultNonNull.contains(false) || acc.errorNonNull then
                val err                         = ErrorContext(ErrorSource.Node, acc.errorCode, acc.errorMessage)
                val (headerChunk, bodyEndChunk) =
                  if pending.isEmpty then (slice.dropRight(1), slice.takeRight(1)) else (pending, slice)
                Pull.output1(ResponseFrame.ErrorHeader(headerChunk, err)) >>
                  Pull.output1(ResponseFrame.ErrorBodyEnd(bodyEndChunk, acc.id, err)) >>
                  scanChunk(scannerStartAt + objectEndAt, StreamState.Header(Chunk.empty), initialState)
              else
                val id    = acc.id.map(_.value).getOrElse(RequestID.Num(0))
                val frame = ResponseFrame.lobsterErrorResponse(
                  id,
                  JrpcErrors.internalError("invalid wire response: no result and/or no error")
                )
                Pull.output1(frame) >>
                  scanChunk(scannerStartAt + objectEndAt, StreamState.Header(Chunk.empty), initialState)

        scanChunk(BytesOffset.zero, phase, state)

      case None =>
        if state.scanState == AwaitTopLevel
        then Pull.done
        else Pull.raiseError(JsonScanException("invalid wire response stream: finished mid-object"))
    }

  stream => go(stream, StreamState.Header(Chunk.empty), initialState).stream

/**
 * Recovers from an error of a response stream only between two response objects.
 *
 * Inside an object, the bytes already sent cannot be completed into valid JSON, so the error goes
 * on: the HTTP connection is cut, and the client sees a network error that it can retry, instead
 * of invalid JSON (a node that reboots in the middle of a response). Between objects, `recover`
 * gets the error and the ids already answered, and can answer the other ids.
 */
def recoverBetweenObjects(
    recover: (Throwable, Set[RequestID]) => Stream[IO, ResponseFrame]
): Pipe[IO, ResponseFrame, ResponseFrame] =
  def step(inObject: Boolean, answered: Set[RequestID], frame: ResponseFrame): (Boolean, Set[RequestID]) =
    frame match
      case _: ResponseFrame.Header | _: ResponseFrame.ErrorHeader => (true, answered)
      case _: ResponseFrame.Body | _: ResponseFrame.ErrorBody     => (inObject, answered)
      case end: ResponseFrame.BodyEnd                             => (false, answered ++ end.id.map(_.value))
      case end: ResponseFrame.ErrorBodyEnd                        => (false, answered ++ end.id.map(_.value))

  def go(s: Stream[IO, ResponseFrame], inObject: Boolean, answered: Set[RequestID]): Pull[IO, ResponseFrame, Unit] =
    s.pull.uncons.attempt.flatMap {
      case Right(Some((frames, rest))) =>
        val (nextInObject, nextAnswered) =
          frames.foldLeft((inObject, answered))((state, frame) => step(state._1, state._2, frame))
        Pull.output(frames) >> go(rest, nextInObject, nextAnswered)
      case Right(None)         => Pull.done
      case Left(e) if inObject => Pull.raiseError[IO](e)
      case Left(e)             => recover(e, answered).pull.echo
    }

  frames => go(frames, inObject = false, Set.empty).stream

private val open         = Chunk.array("[".getBytes("UTF-8"))
private val comma        = Chunk.array(",".getBytes("UTF-8"))
private val close        = Chunk.array("]".getBytes("UTF-8"))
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
 * For [[Shape.Multiple]] the output is a JSON array — commas separate objects, never appearing
 * before the first one or after the last. Object boundaries are [[ResponseFrame.BodyEnd]] and
 * [[ResponseFrame.ErrorBodyEnd]]; a comma is emitted before any frame that follows one of those.
 */
def encode(shape: Shape): Pipe[IO, ResponseFrame, Chunk[Byte]] =

  shape match
    case Shape.Single =>
      frames => frames.map(wireBytes)

    case Shape.Multiple =>
      def go(s: Stream[IO, ResponseFrame], pendingComma: Boolean): Pull[IO, Chunk[Byte], Unit] =
        s.pull.uncons1.flatMap:
          case Some((frame, rest)) =>
            val prefix      = if pendingComma then Pull.output1(comma) else Pull.done
            val nextPending = frame match
              case _: ResponseFrame.BodyEnd | _: ResponseFrame.ErrorBodyEnd => true
              case _                                                        => false
            prefix >> Pull.output1(wireBytes(frame)) >> go(rest, nextPending)
          case None => Pull.done

      frames => Stream.emit(open) ++ go(frames, false).stream ++ Stream.emit(close)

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
    require(limit > 0, s"limit must be positive, got $limit")

    def emitQueue(acc: scala.collection.immutable.Queue[Either[A, Chunk[A]]]): Pull[F, Either[A, Chunk[A]], Unit] =
      if acc.isEmpty then Pull.done else Pull.output(Chunk.from(acc))

    def go(pending: Chunk[A], s: Stream[F, A]): Pull[F, Either[A, Chunk[A]], Unit] =
      s.pull.uncons.flatMap:
        case Some((hd, tl)) => doChunk(hd, tl, pending, scala.collection.immutable.Queue.empty)
        case None           => if pending.isEmpty then Pull.done else Pull.output1(Right(pending))

    @tailrec
    def doChunk(
        chunk: Chunk[A],
        rest: Stream[F, A],
        pending: Chunk[A],
        acc: scala.collection.immutable.Queue[Either[A, Chunk[A]]]
    ): Pull[F, Either[A, Chunk[A]], Unit] =
      if chunk.isEmpty then emitQueue(acc) >> go(pending, rest)
      else if pending.isEmpty && !p(chunk(0)) then
        chunk.indexWhere(p) match
          case None =>
            val lefts = chunk.map(Left(_))
            val out   = if acc.isEmpty then lefts else Chunk.from(acc) ++ lefts
            Pull.output(out) >> go(Chunk.empty, rest)
          case Some(i) =>
            val (falses, tail) = chunk.splitAt(i)
            doChunk(tail, rest, Chunk.empty, acc.enqueueAll(falses.toList.map(Left(_))))
      else
        chunk.indexWhere(!p(_)) match
          case None =>
            if pending.size + chunk.size < limit then emitQueue(acc) >> go(pending ++ chunk, rest)
            else
              val (prefix, suffix) = chunk.splitAt(limit - pending.size)
              doChunk(suffix, rest, Chunk.empty, acc.enqueue(Right(pending ++ prefix)))
          case Some(i) =>
            val (trues, tail) = chunk.splitAt(i)
            if pending.size + trues.size <= limit then
              doChunk(tail, rest, Chunk.empty, acc.enqueue(Right(pending ++ trues)))
            else
              val (prefix, suffix) = trues.splitAt(limit - pending.size)
              doChunk(suffix ++ tail, rest, Chunk.empty, acc.enqueue(Right(pending ++ prefix)))

    go(Chunk.empty, stream).stream
