package lobster.jsonrpc.scanner

import ScanDispatch.*
import cats.data.Chain
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.RaiseThrowable
import fs2.Stream
import scala.annotation.switch
import scala.annotation.tailrec
import tools.jackson.core.ObjectReadContext
import tools.jackson.core.async.ByteArrayFeeder
import tools.jackson.core.json.JsonFactory

object NonBlockingJsonScanner:

  val jsonFactory = JsonFactory()

  /**
   * Result of one token-scanning pass
   */
  private enum CutResult[+S]:
    case Done(objectStartAt: BytesOffset, objectEndAt: BytesOffset, acc: S)
    case Continue(
        scanState: ScanState,
        acc: S,
        depthToSkip: DepthToSkip = DepthToSkip.zero,
        previousKey: PreviousKey = PreviousKey.absent,
        objectStartAt: BytesOffset = BytesOffset.zero
    )
    case TopLevelArray(at: BytesOffset)
    case Error(e: JsonScanException)

  /**
   * fs2 [[Pipe]] that incrementally scans a raw byte stream and emits one decoded `A` per
   * complete root-level JSON object. A single Jackson non-blocking parser is allocated per pipe
   * invocation and shared across chunks, handling JSON-RPC streaming array envelopes transparently.
   */
  def pipe[F[_]: RaiseThrowable, S, A](using decoder: JsonObjectDecoder[S, A]): Pipe[F, Byte, A] =
    val parser                              = jsonFactory.createNonBlockingByteArrayParser(ObjectReadContext.empty())
    val feeder                              = parser.nonBlockingInputFeeder().asInstanceOf[ByteArrayFeeder]
    val initialState: CutResult.Continue[S] =
      CutResult.Continue(AwaitTopLevel, decoder.initAccumulator(), DepthToSkip.zero)

    /**
     * Drains all tokens buffered by the Jackson parser,
     * advancing the state machine until `ID_NOT_AVAILABLE` (chunk exhausted) or a
     * boundary `}`, top-level `[` or top-level `]`.
     */
    def computeCut(
        state: CutResult.Continue[S]
    ): CutResult[S] =

      val baseParserOffset = parser.currentLocation().getByteOffset()
      inline def offset    = parser.currentLocation().getByteOffset() - baseParserOffset

      @tailrec
      def loop(
          scanState: ScanState,
          acc: S,
          depthToSkip: DepthToSkip,
          previousKey: PreviousKey,
          objectStartAt: BytesOffset
      ): CutResult[S] =
        val token = parser.nextToken

        (ScanDispatch.computeKey(token, scanState, depthToSkip.isSkipping, previousKey.isDefined): @switch) match

          case NOT_AVAILABLE_AWAIT_TOP_LEVEL | NOT_AVAILABLE_IN_ROOT_FLAT | NOT_AVAILABLE_IN_ROOT_HAS_PREV_KEY |
              NOT_AVAILABLE_IN_ROOT_SKIPPING =>
            CutResult.Continue(scanState, acc, depthToSkip, previousKey, objectStartAt)

          case START_OBJECT_AWAIT_TOP_LEVEL =>
            loop(InRootObject, acc, DepthToSkip.zero, PreviousKey.absent, BytesOffset(offset - 1))
          case START_OBJECT_IN_ROOT_FLAT =>
            loop(InRootObject, acc, DepthToSkip(1), PreviousKey.absent, objectStartAt)
          case START_OBJECT_IN_ROOT_HAS_PREV_KEY =>
            val newAcc = decoder.handleJsonMember(acc, previousKey.get, token, JsonTokenReader(parser))
            loop(InRootObject, newAcc, DepthToSkip(1), PreviousKey.absent, objectStartAt)
          case START_OBJECT_IN_ROOT_SKIPPING =>
            loop(InRootObject, acc, depthToSkip.inc, PreviousKey.absent, objectStartAt)

          case END_OBJECT_AWAIT_TOP_LEVEL | END_OBJECT_IN_ROOT_FLAT =>
            CutResult.Done(objectStartAt, BytesOffset(offset), acc)
          case END_OBJECT_IN_ROOT_HAS_PREV_KEY =>
            val newAcc = decoder.handleJsonMember(acc, previousKey.get, token, JsonTokenReader(parser))
            loop(InRootObject, newAcc, DepthToSkip.zero, PreviousKey.absent, objectStartAt)
          case END_OBJECT_IN_ROOT_SKIPPING =>
            loop(InRootObject, acc, depthToSkip.dec, PreviousKey.absent, objectStartAt)

          case START_ARRAY_AWAIT_TOP_LEVEL =>
            CutResult.TopLevelArray(BytesOffset(offset))
          case START_ARRAY_IN_ROOT_FLAT =>
            loop(InRootObject, acc, DepthToSkip(1), PreviousKey.absent, objectStartAt)
          case START_ARRAY_IN_ROOT_HAS_PREV_KEY =>
            val newAcc = decoder.handleJsonMember(acc, previousKey.get, token, JsonTokenReader(parser))
            loop(InRootObject, newAcc, DepthToSkip(1), PreviousKey.absent, objectStartAt)
          case START_ARRAY_IN_ROOT_SKIPPING =>
            loop(InRootObject, acc, depthToSkip.inc, PreviousKey.absent, objectStartAt)

          case END_ARRAY_AWAIT_TOP_LEVEL | END_ARRAY_IN_ROOT_FLAT =>
            CutResult.TopLevelArray(BytesOffset(offset))
          case END_ARRAY_IN_ROOT_HAS_PREV_KEY =>
            val newAcc = decoder.handleJsonMember(acc, previousKey.get, token, JsonTokenReader(parser))
            loop(InRootObject, newAcc, DepthToSkip.zero, PreviousKey.absent, objectStartAt)
          case END_ARRAY_IN_ROOT_SKIPPING =>
            loop(InRootObject, acc, depthToSkip.dec, PreviousKey.absent, objectStartAt)

          case PROPERTY_NAME_AWAIT_TOP_LEVEL | PROPERTY_NAME_IN_ROOT_FLAT =>
            loop(InRootObject, acc, DepthToSkip.zero, PreviousKey.of(parser.currentName()), objectStartAt)
          case PROPERTY_NAME_IN_ROOT_HAS_PREV_KEY =>
            val newAcc = decoder.handleJsonMember(acc, previousKey.get, token, JsonTokenReader(parser))
            loop(InRootObject, newAcc, DepthToSkip.zero, PreviousKey.absent, objectStartAt)
          case PROPERTY_NAME_IN_ROOT_SKIPPING =>
            loop(InRootObject, acc, depthToSkip, PreviousKey.absent, objectStartAt)

          case VALUE_AWAIT_TOP_LEVEL =>
            loop(AwaitTopLevel, acc, DepthToSkip.zero, PreviousKey.absent, objectStartAt)
          case OTHER_IN_ROOT_FLAT =>
            CutResult.Error(JsonScanException(s"unexpected value token $token without preceding field name"))
          case OTHER_IN_ROOT_HAS_PREV_KEY =>
            val newAcc = decoder.handleJsonMember(acc, previousKey.get, token, JsonTokenReader(parser))
            loop(InRootObject, newAcc, DepthToSkip.zero, PreviousKey.absent, objectStartAt)
          case OTHER_IN_ROOT_SKIPPING =>
            loop(InRootObject, acc, depthToSkip, PreviousKey.absent, objectStartAt)

          case _ =>
            CutResult.Error(JsonScanException(s"impossible dispatch key for token $token"))

      loop(state.scanState, state.acc, state.depthToSkip, state.previousKey, state.objectStartAt)

    /**
     * Feeds each incoming chunk to the Jackson [[ByteArrayFeeder]] then delegates to
     * [[processChunk]]. Raises a [[JsonException]] if the stream ends while a root object is
     * still open.
     */
    def go(
        stream: Stream[F, Byte],
        pending: Chain[Chunk[Byte]],
        state: CutResult.Continue[S]
    ): Pull[F, A, Unit] =
      stream.pull.uncons.flatMap {
        case Some((head, tail)) =>
          val chunkSlice = head.toArraySlice
          feeder.feedInput(chunkSlice.values, chunkSlice.offset, chunkSlice.offset + chunkSlice.length)

          /**
           * Extracts and emits all complete JSON objects from the current chunk, advancing
           * `scannerStartAt`. When the chunk ends mid-object, the partial.
           */
          def scanChunk(
              scannerStartAt: BytesOffset,
              pending: Chain[Chunk[Byte]],
              state: CutResult.Continue[S]
          ): Pull[F, A, Unit] =
            computeCut(state) match
              case CutResult.Done(objectStartAt, objectEndAt, acc) =>
                val slice = head.drop((scannerStartAt + objectStartAt).toInt).take(objectStartAt.until(objectEndAt))
                Pull.output1(decoder.build(acc, pending :+ slice)) >>
                  scanChunk(scannerStartAt + objectEndAt, Chain.empty, initialState)

              case cont: CutResult.Continue[S] =>
                cont.scanState match
                  case AwaitTopLevel =>
                    go(tail, Chain.empty, cont)
                  case InRootObject =>
                    val remaining: Chunk[Byte]           = head.drop((scannerStartAt + cont.objectStartAt).toInt)
                    val nextState: CutResult.Continue[S] =
                      CutResult.Continue(cont.scanState, cont.acc, cont.depthToSkip, cont.previousKey)
                    go(tail, if remaining.isEmpty then pending else pending :+ remaining, nextState)

              case CutResult.TopLevelArray(at) =>
                scanChunk(scannerStartAt + at, Chain.empty, initialState)

              case CutResult.Error(e) => Pull.raiseError[F](e)

          scanChunk(BytesOffset.zero, pending, state)

        case None =>
          if state == initialState
          then Pull.done
          else Pull.raiseError(JsonScanException("invalid wire response stream: finished mid-object"))
      }

    stream => go(stream, Chain.empty, initialState).stream
