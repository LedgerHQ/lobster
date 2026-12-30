// SPDX-FileCopyrightText: 2024 Ledger SAS
// SPDX-License-Identifier: Apache-2.0

package lobster.scanner

import ScanState.*
import lobster.IDContext
import scala.annotation.switch
import scala.annotation.tailrec
import scala.util.control.NonFatal
import tools.jackson.core.JsonToken
import tools.jackson.core.ObjectReadContext
import tools.jackson.core.StreamReadConstraints
import tools.jackson.core.async.ByteArrayFeeder
import tools.jackson.core.json.JsonFactory

object NonBlockingJsonScanner:

  val jsonFactory = JsonFactory
    .builder()
    .streamReadConstraints(
      StreamReadConstraints.builder().maxNestingDepth(Int.MaxValue).build()
    )
    .build()

  private[lobster] enum ResultState:
    case Absent, Null, NonNull

  @FunctionalInterface
  private[lobster] trait MemberHandler:
    def apply(acc: Acc, key: String, token: JsonToken, reader: JsonTokenReader, from: Int, to: Int): Acc

  private[lobster] case class Acc(
      id: IDContext.Final = IDContext.Absent,
      resultState: ResultState = ResultState.Absent,
      errorNonNull: Boolean = false,
      errorCode: Option[Int] = None,
      errorMessage: Option[String] = None,
      method: Boolean = false // a top-level `method`: a request or notification, not a response
  )

  /**
   * Result of one token-scanning pass.
   *
   * `previousKeyStartOffset` and `objectStartParserOffset` are parser-lifetime byte offsets
   * (not chunk-relative). They are preserved across chunk boundaries — only `objectStartAt`,
   * which is chunk-relative, is reset to zero by the caller when continuing into a new chunk.
   */
  private[lobster] enum CutResult:
    case Done(objectStartAt: BytesOffset, objectEndAt: BytesOffset, acc: Acc)
    case Continue(
        scanState: ScanState,
        acc: Acc,
        depthToSkip: DepthToSkip = DepthToSkip.zero,
        previousKey: PreviousKey = PreviousKey.absent,
        previousKeyStartOffset: Long = 0L,
        objectStartAt: BytesOffset = BytesOffset.zero,
        objectStartParserOffset: Long = 0L
    )
    case TopLevelArray(at: BytesOffset)
    case Error(e: JsonScanException)

  /**
   * Holds a single Jackson non-blocking parser instance. Exposes [[computeCut]] to drain all
   * available tokens and advance the state machine, and [[resetObjectStart]] to clone a
   * [[CutResult.Continue]] with its objectStartAt reset to zero.
   *
   * `handleJsonMember` receives, in addition to the value token, the byte offsets of the
   * `"key":value` slice relative to the start of the current root object. The slice
   * `[memberFrom, memberTo)` indexes into the concatenated bytes emitted for the response.
   */
  private[lobster] class ScanSession(
      handleJsonMember: MemberHandler
  ):

    private val parser          = jsonFactory.createNonBlockingByteArrayParser(ObjectReadContext.empty())
    val feeder: ByteArrayFeeder =
      parser.nonBlockingInputFeeder().asInstanceOf[ByteArrayFeeder] // scalafix:ok DisableSyntax.asInstanceOf

    val initialState: CutResult.Continue = CutResult.Continue(AwaitTopLevel, Acc(), DepthToSkip.zero)

    // AwaitTopLevel also occurs between array elements. Let the parser check the closing bracket.
    def finish(): Unit =
      feeder.endOfInput()
      try if parser.nextToken() != null then throw JsonScanException("unexpected trailing JSON token")
      catch case NonFatal(e) => throw JsonScanException(e.getMessage)

    /**
     * Drains all tokens buffered by the Jackson parser, advancing the state machine until
     * `ID_NOT_AVAILABLE` (chunk exhausted) or a boundary `}`, top-level `[` or top-level `]`.
     */
    def computeCut(state: CutResult.Continue): CutResult =

      val baseParserOffset = parser.currentLocation().getByteOffset()
      inline def offset    = parser.currentLocation().getByteOffset() - baseParserOffset

      @tailrec
      def loop(
          scanState: ScanState,
          acc: Acc,
          depthToSkip: DepthToSkip,
          previousKey: PreviousKey,
          previousKeyStartOffset: Long,
          objectStartAt: BytesOffset,
          objectStartParserOffset: Long
      ): CutResult =
        var tokenErr: Throwable | Null = null
        val token                      =
          try parser.nextToken
          catch
            case NonFatal(e) =>
              tokenErr = e
              null

        inline def tokenStartParserOffset = parser.currentTokenLocation().getByteOffset() - 1

        inline def callMember(): Acc =
          val from = (previousKeyStartOffset - objectStartParserOffset).toInt
          val to   = (parser.currentLocation().getByteOffset() - objectStartParserOffset).toInt
          handleJsonMember(acc, previousKey.get, token, JsonTokenReader(parser), from, to)

        if tokenErr != null then CutResult.Error(JsonScanException(tokenErr.getMessage))
        else
          (scanState.computeKey(token): @switch) match

            case NOT_AVAILABLE =>
              CutResult.Continue(
                scanState,
                acc,
                depthToSkip,
                previousKey,
                previousKeyStartOffset,
                objectStartAt,
                objectStartParserOffset
              )

            case START_OBJECT_AWAIT_TOP_LEVEL =>
              val objectStartParserOffset = tokenStartParserOffset
              loop(
                InObject,
                acc,
                DepthToSkip.zero,
                PreviousKey.absent,
                0L,
                BytesOffset((tokenStartParserOffset - baseParserOffset).toInt),
                objectStartParserOffset
              )
            case START_OBJECT_IN_OBJECT =>
              loop(
                InObjectSkipping,
                acc,
                DepthToSkip(1),
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )
            case START_OBJECT_IN_OBJECT_HAS_PREV_KEY =>
              val nextAcc = callMember()
              if previousKey.get == "error" then
                loop(
                  InErrorObject,
                  nextAcc,
                  DepthToSkip.zero,
                  PreviousKey.absent,
                  0L,
                  objectStartAt,
                  objectStartParserOffset
                )
              else
                loop(
                  InObjectSkipping,
                  nextAcc,
                  DepthToSkip(1),
                  PreviousKey.absent,
                  0L,
                  objectStartAt,
                  objectStartParserOffset
                )
            case START_OBJECT_IN_OBJECT_SKIPPING =>
              loop(
                InObjectSkipping,
                acc,
                depthToSkip.inc,
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )

            case END_OBJECT_IN_OBJECT =>
              CutResult.Done(objectStartAt, BytesOffset(offset), acc)
            case END_OBJECT_IN_OBJECT_SKIPPING =>
              val newDepth = depthToSkip.dec
              loop(
                if newDepth.isSkipping then InObjectSkipping else InObject,
                acc,
                newDepth,
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )

            case START_ARRAY_AWAIT_TOP_LEVEL =>
              CutResult.TopLevelArray(BytesOffset(offset))
            case START_ARRAY_IN_OBJECT =>
              loop(
                InObjectSkipping,
                acc,
                DepthToSkip(1),
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )
            case START_ARRAY_IN_OBJECT_HAS_PREV_KEY =>
              loop(
                InObjectSkipping,
                callMember(),
                DepthToSkip(1),
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )
            case START_ARRAY_IN_OBJECT_SKIPPING =>
              loop(
                InObjectSkipping,
                acc,
                depthToSkip.inc,
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )

            case END_ARRAY_AWAIT_TOP_LEVEL =>
              CutResult.TopLevelArray(BytesOffset(offset))
            case END_ARRAY_IN_OBJECT_SKIPPING =>
              val newDepth = depthToSkip.dec
              loop(
                if newDepth.isSkipping then InObjectSkipping else InObject,
                acc,
                newDepth,
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )

            case PROPERTY_NAME_IN_OBJECT =>
              loop(
                InObjectHasPrevKey,
                acc,
                DepthToSkip.zero,
                PreviousKey.of(parser.currentName()),
                tokenStartParserOffset,
                objectStartAt,
                objectStartParserOffset
              )
            case PROPERTY_NAME_IN_OBJECT_SKIPPING =>
              loop(InObjectSkipping, acc, depthToSkip, PreviousKey.absent, 0L, objectStartAt, objectStartParserOffset)

            case VALUE_AWAIT_TOP_LEVEL =>
              loop(AwaitTopLevel, acc, DepthToSkip.zero, PreviousKey.absent, 0L, objectStartAt, objectStartParserOffset)
            case VALUE_IN_OBJECT_HAS_PREV_KEY =>
              loop(
                InObject,
                callMember(),
                DepthToSkip.zero,
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )
            case VALUE_IN_OBJECT_SKIPPING =>
              loop(InObjectSkipping, acc, depthToSkip, PreviousKey.absent, 0L, objectStartAt, objectStartParserOffset)

            case END_ERROR_OBJECT =>
              loop(InObject, acc, DepthToSkip.zero, PreviousKey.absent, 0L, objectStartAt, objectStartParserOffset)

            case PROPERTY_NAME_IN_ERROR_OBJECT =>
              loop(
                InErrorObjectHasPrevKey,
                acc,
                DepthToSkip.zero,
                PreviousKey.of(parser.currentName()),
                0L,
                objectStartAt,
                objectStartParserOffset
              )

            case VALUE_IN_ERROR_OBJECT =>
              val nextAcc = previousKey.get match
                case "code" if token == JsonToken.VALUE_NUMBER_INT =>
                  val code =
                    try Some(parser.getIntValue())
                    catch case NonFatal(_) => None
                  acc.copy(errorCode = code)
                case "message" if token == JsonToken.VALUE_STRING =>
                  acc.copy(errorMessage = Some(parser.getString()))
                case _ => acc
              loop(
                InErrorObject,
                nextAcc,
                DepthToSkip.zero,
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )

            case START_NESTED_IN_ERROR_OBJECT =>
              loop(
                InErrorObjectSkipping,
                acc,
                DepthToSkip(1),
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )

            case START_NESTED_IN_ERROR_SKIPPING =>
              loop(
                InErrorObjectSkipping,
                acc,
                depthToSkip.inc,
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )

            case END_NESTED_IN_ERROR_SKIPPING =>
              val newDepth = depthToSkip.dec
              loop(
                if newDepth.isSkipping then InErrorObjectSkipping else InErrorObject,
                acc,
                newDepth,
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )

            case SKIP_IN_ERROR_SKIPPING =>
              loop(
                InErrorObjectSkipping,
                acc,
                depthToSkip,
                PreviousKey.absent,
                0L,
                objectStartAt,
                objectStartParserOffset
              )

            case MALFORMED_JSON =>
              CutResult.Error(JsonScanException(s"malformed JSON: unexpected $token in scan state $scanState"))

            case _ =>
              CutResult.Error(JsonScanException(s"Non handled dispatch key for token $token"))

      loop(
        state.scanState,
        state.acc,
        state.depthToSkip,
        state.previousKey,
        state.previousKeyStartOffset,
        state.objectStartAt,
        state.objectStartParserOffset
      )
