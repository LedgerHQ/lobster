package lobster.scanner

import ScanState.*
import lobster.RequestID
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

  private[lobster] case class Acc(
      id: Option[RequestID] = None,
      resultNonNull: Option[Boolean] = None,
      errorNonNull: Boolean = false
  )

  /**
   * Result of one token-scanning pass.
   */
  private[lobster] enum CutResult:
    case Done(objectStartAt: BytesOffset, objectEndAt: BytesOffset, acc: Acc)
    case Continue(
        scanState: ScanState,
        acc: Acc,
        depthToSkip: DepthToSkip = DepthToSkip.zero,
        previousKey: PreviousKey = PreviousKey.absent,
        objectStartAt: BytesOffset = BytesOffset.zero
    )
    case TopLevelArray(at: BytesOffset)
    case Error(e: JsonScanException)

  /**
   * Holds a single Jackson non-blocking parser instance. Exposes [[computeCut]] to drain all
   * available tokens and advance the state machine, and [[resetObjectStart]] to clone a
   * [[CutResult.Continue]] with its objectStartAt reset to zero.
   */
  private[lobster] class ScanSession(handleJsonMember: (Acc, String, JsonToken, JsonTokenReader) => Acc):

    private val parser          = jsonFactory.createNonBlockingByteArrayParser(ObjectReadContext.empty())
    val feeder: ByteArrayFeeder = parser.nonBlockingInputFeeder().asInstanceOf[ByteArrayFeeder]

    val initialState: CutResult.Continue = CutResult.Continue(AwaitTopLevel, Acc(), DepthToSkip.zero)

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
          objectStartAt: BytesOffset
      ): CutResult =
        val token =
          try parser.nextToken
          catch case NonFatal(e) => return CutResult.Error(JsonScanException(e.getMessage))

        (scanState.computeKey(token): @switch) match

          case NOT_AVAILABLE =>
            CutResult.Continue(scanState, acc, depthToSkip, previousKey, objectStartAt)

          case START_OBJECT_AWAIT_TOP_LEVEL =>
            loop(InObject, acc, DepthToSkip.zero, PreviousKey.absent, BytesOffset(offset - 1))
          case START_OBJECT_IN_OBJECT =>
            loop(InObjectSkipping, acc, DepthToSkip(1), PreviousKey.absent, objectStartAt)
          case START_OBJECT_IN_OBJECT_HAS_PREV_KEY =>
            val newAcc = handleJsonMember(acc, previousKey.get, token, JsonTokenReader(parser))
            loop(InObjectSkipping, newAcc, DepthToSkip(1), PreviousKey.absent, objectStartAt)
          case START_OBJECT_IN_OBJECT_SKIPPING =>
            loop(InObjectSkipping, acc, depthToSkip.inc, PreviousKey.absent, objectStartAt)

          case END_OBJECT_IN_OBJECT =>
            CutResult.Done(objectStartAt, BytesOffset(offset), acc)
          case END_OBJECT_IN_OBJECT_SKIPPING =>
            val newDepth = depthToSkip.dec
            loop(
              if newDepth.isSkipping then InObjectSkipping else InObject,
              acc,
              newDepth,
              PreviousKey.absent,
              objectStartAt
            )

          case START_ARRAY_AWAIT_TOP_LEVEL =>
            CutResult.TopLevelArray(BytesOffset(offset))
          case START_ARRAY_IN_OBJECT =>
            loop(InObjectSkipping, acc, DepthToSkip(1), PreviousKey.absent, objectStartAt)
          case START_ARRAY_IN_OBJECT_HAS_PREV_KEY =>
            val newAcc = handleJsonMember(acc, previousKey.get, token, JsonTokenReader(parser))
            loop(InObjectSkipping, newAcc, DepthToSkip(1), PreviousKey.absent, objectStartAt)
          case START_ARRAY_IN_OBJECT_SKIPPING =>
            loop(InObjectSkipping, acc, depthToSkip.inc, PreviousKey.absent, objectStartAt)

          case END_ARRAY_AWAIT_TOP_LEVEL =>
            CutResult.TopLevelArray(BytesOffset(offset))
          case END_ARRAY_IN_OBJECT_SKIPPING =>
            val newDepth = depthToSkip.dec
            loop(
              if newDepth.isSkipping then InObjectSkipping else InObject,
              acc,
              newDepth,
              PreviousKey.absent,
              objectStartAt
            )

          case PROPERTY_NAME_IN_OBJECT =>
            loop(InObjectHasPrevKey, acc, DepthToSkip.zero, PreviousKey.of(parser.currentName()), objectStartAt)
          case PROPERTY_NAME_IN_OBJECT_SKIPPING =>
            loop(InObjectSkipping, acc, depthToSkip, PreviousKey.absent, objectStartAt)

          case VALUE_AWAIT_TOP_LEVEL =>
            loop(AwaitTopLevel, acc, DepthToSkip.zero, PreviousKey.absent, objectStartAt)
          case VALUE_IN_OBJECT_HAS_PREV_KEY =>
            val newAcc = handleJsonMember(acc, previousKey.get, token, JsonTokenReader(parser))
            loop(InObject, newAcc, DepthToSkip.zero, PreviousKey.absent, objectStartAt)
          case VALUE_IN_OBJECT_SKIPPING =>
            loop(InObjectSkipping, acc, depthToSkip, PreviousKey.absent, objectStartAt)

          case MALFORMED_JSON =>
            CutResult.Error(JsonScanException(s"malformed JSON: unexpected $token in scan state $scanState"))

          case _ =>
            CutResult.Error(JsonScanException(s"Non handled dispatch key for token $token"))

      loop(state.scanState, state.acc, state.depthToSkip, state.previousKey, state.objectStartAt)
