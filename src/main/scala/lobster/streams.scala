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
import tools.jackson.core.JsonToken

/**
 * Lifecycle phase for the current JSON object in the stream.
 */
private enum StreamState:
  case Header(pending: Chunk[Byte])
  case Body

/**
 * fs2 [[Pipe]] that incrementally scans a raw byte stream and emits [[ResponseFrame]]s.
 */
def decode: Pipe[IO, Byte, ResponseFrame] =
  import JsonToken.*

  def handleJsonMember(acc: Acc, key: String, valueType: JsonToken, valueReader: JsonTokenReader): Acc =
    key match
      case "id" =>
        valueType match
          case VALUE_NUMBER_INT => acc.copy(id = Some(RequestID.Num(valueReader.readInt)))
          case VALUE_STRING     => acc.copy(id = Some(RequestID.Txt(valueReader.readString)))
          case _                => acc
      case "result" =>
        if acc.resultNonNull.isDefined then acc
        else if valueType == VALUE_NULL then acc.copy(resultNonNull = Some(false))
        else acc.copy(resultNonNull = Some(true))
      case "error" =>
        if valueType != VALUE_NULL then acc.copy(errorNonNull = true)
        else acc
      case _ => acc

  def isHeaderPassed(acc: Acc): Boolean = acc.resultNonNull.contains(true)

  val session      = NonBlockingJsonScanner.ScanSession(handleJsonMember)
  val initialState = session.initialState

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
                go(
                  tail,
                  StreamState.Body,
                  CutResult.Continue(cont.scanState, cont.acc, cont.depthToSkip, cont.previousKey, BytesOffset.zero)
                )

            // Chunk exhausted mid-object, header just passed — transition to Body and flush
            case (StreamState.Header(pending), cont: CutResult.Continue) =>
              val remaining = head.drop((scannerStartAt + cont.objectStartAt).toInt)
              if isHeaderPassed(cont.acc) then
                Pull.output1(ResponseFrame.Header(pending ++ remaining)) >>
                  go(
                    tail,
                    StreamState.Body,
                    CutResult
                      .Continue(cont.scanState, cont.acc, cont.depthToSkip, cont.previousKey, BytesOffset.zero)
                  )
              else
                go(
                  tail,
                  StreamState.Header(pending ++ remaining),
                  CutResult.Continue(cont.scanState, cont.acc, cont.depthToSkip, cont.previousKey, BytesOffset.zero)
                )

            // Object complete, in body-streaming mode — emit BodyEnd with final slice
            case (StreamState.Body, CutResult.Done(objectStartAt, objectEndAt, acc)) =>
              val slice = head.drop((scannerStartAt + objectStartAt).toInt).take(objectStartAt.until(objectEndAt))
              Pull.output1(ResponseFrame.BodyEnd(slice, acc.id)) >>
                scanChunk(scannerStartAt + objectEndAt, StreamState.Header(Chunk.empty), initialState)

            // Object complete, header mode — decide whether to stream or buffer
            case (StreamState.Header(pending), CutResult.Done(objectStartAt, objectEndAt, acc)) =>
              val slice = head.drop((scannerStartAt + objectStartAt).toInt).take(objectStartAt.until(objectEndAt))
              if isHeaderPassed(acc) then
                val (headerChunk, bodyEndChunk) =
                  if pending.isEmpty then (slice, Chunk.empty[Byte]) else (pending, slice)
                Pull.output1(ResponseFrame.Header(headerChunk)) >>
                  Pull.output1(ResponseFrame.BodyEnd(bodyEndChunk, acc.id)) >>
                  scanChunk(scannerStartAt + objectEndAt, StreamState.Header(Chunk.empty), initialState)
              else
                val id    = acc.id.getOrElse(RequestID.Num(0))
                val frame =
                  if acc.resultNonNull.contains(false) || acc.errorNonNull then
                    ResponseFrame.Error(id, pending ++ slice)
                  else
                    ResponseFrame.lobsterErrorResponse(
                      id,
                      JrpcError(-32603, "invalid wire response: no result and/or no error", None)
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
 * fs2 [[Pipe]] that encodes a [[ResponseFrame]] stream into a raw byte stream.
 */
def encode(shape: Shape): Pipe[IO, ResponseFrame, Chunk[Byte]] =
  shape match
    case Shape.Single =>
      _.flatMap:
        case ResponseFrame.Header(chunk)      => Stream.emit(chunk)
        case ResponseFrame.Body(chunk)        => Stream.emit(chunk)
        case ResponseFrame.BodyEnd(chunk, _)  => Stream.emit(chunk)
        case ResponseFrame.Error(_, chunk, _) => Stream.emit(chunk)

    case Shape.Multiple =>
      val open  = Chunk.array("[".getBytes("UTF-8"))
      val comma = Chunk.array(",".getBytes("UTF-8"))
      val close = Chunk.array("]".getBytes("UTF-8"))

      def go(s: Stream[IO, ResponseFrame], needComma: Boolean): Pull[IO, Chunk[Byte], Unit] =
        s.pull.uncons1.flatMap:
          case Some((frame, rest)) =>
            frame match
              case ResponseFrame.Header(chunk) =>
                (if needComma then Pull.output1(comma) else Pull.done) >>
                  Pull.output1(chunk) >> go(rest, false)

              case ResponseFrame.Body(chunk) =>
                val emit =
                  if needComma then Pull.output1(comma) >> Pull.output1(chunk)
                  else Pull.output1(chunk)
                emit >> go(rest, false)

              case ResponseFrame.BodyEnd(chunk, _) =>
                val prefix = if needComma then Pull.output1(comma) else Pull.done
                prefix >> (if chunk.isEmpty then Pull.done else Pull.output1(chunk)) >> go(rest, true)

              case ResponseFrame.Error(_, chunk, _) =>
                (if needComma then Pull.output1(comma) else Pull.done) >>
                  Pull.output1(chunk) >> go(rest, true)

          case None => Pull.done

      responses => Stream.emit(open) ++ go(responses, false).stream ++ Stream.emit(close)
