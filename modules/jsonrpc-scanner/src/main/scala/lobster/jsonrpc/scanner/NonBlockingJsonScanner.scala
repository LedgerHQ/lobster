package lobster.jsonrpc.scanner

import cats.data.Chain
import com.fasterxml.jackson.core.JsonFactory
import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.core.JsonToken
import com.fasterxml.jackson.core.async.ByteArrayFeeder
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.RaiseThrowable
import fs2.Stream
import fs2.data.json.JsonException
import scala.annotation.tailrec

private enum ScanState:
  case AwaitTopLevel
  case InRootObject(previousKey: Option[String])

private enum CutResult[+S]:
  case Done(at: Long, acc: S)
  case Continue(scanState: ScanState, acc: S, skipDepth: Int = 0)
  case TopLevelArray(at: Long)

object NonBlockingJsonScanner:

  val jsonFactory = JsonFactory()

  def pipe[F[_]: RaiseThrowable, S, A](using decoder: JsonObjectDecoder[S, A]): Pipe[F, Byte, A] =
    val parser: JsonParser                  = jsonFactory.createNonBlockingByteArrayParser()
    val feeder: ByteArrayFeeder             = parser.getNonBlockingInputFeeder().asInstanceOf[ByteArrayFeeder]
    val initialState: CutResult.Continue[S] = CutResult.Continue(ScanState.AwaitTopLevel, decoder.initAccumulator(), 0)

    def computeCut(
        state: CutResult.Continue[S]
    ): CutResult[S] =
      import ScanState._
      import JsonToken._

      val baseParserOffset = parser.currentLocation().getByteOffset()
      inline def offset    = parser.currentLocation().getByteOffset() - baseParserOffset

      @tailrec
      def loop(scanState: ScanState, acc: S, skipDepth: Int): CutResult[S] =
        val token = parser.nextToken()
        if token == NOT_AVAILABLE then CutResult.Continue(scanState, acc, skipDepth)
        else if skipDepth > 0 then
          token match
            case START_OBJECT | START_ARRAY => loop(scanState, acc, skipDepth + 1)
            case END_OBJECT | END_ARRAY     => loop(scanState, acc, skipDepth - 1)
            case _                          => loop(scanState, acc, skipDepth)
        else
          (scanState, token) match
            case (AwaitTopLevel, START_OBJECT) =>
              loop(InRootObject(None), acc, 0)
            case (AwaitTopLevel, START_ARRAY | END_ARRAY) =>
              CutResult.TopLevelArray(offset)
            case (AwaitTopLevel, _) =>
              loop(AwaitTopLevel, acc, 0)

            case (InRootObject(_), END_OBJECT) =>
              CutResult.Done(offset, acc)
            case (InRootObject(_), FIELD_NAME) =>
              loop(InRootObject(Some(parser.currentName())), acc, 0)
            case (InRootObject(Some(key)), START_OBJECT | START_ARRAY) =>
              val newAcc = decoder.handleJsonMember(acc, key, token, JsonTokenReader(parser))
              loop(InRootObject(None), newAcc, 1)
            case (InRootObject(None), START_OBJECT | START_ARRAY) =>
              loop(InRootObject(None), acc, 1)
            case (InRootObject(Some(key)), _) =>
              val newAcc = decoder.handleJsonMember(acc, key, token, JsonTokenReader(parser))
              loop(InRootObject(None), newAcc, 0)
            case (InRootObject(None), other) =>
              throw JsonException(s"unexpected value token $other without preceding field name")

      loop(state.scanState, state.acc, state.skipDepth)

    def go(
        stream: Stream[F, Byte],
        pending: Chain[Chunk[Byte]],
        state: CutResult.Continue[S]
    ): Pull[F, A, Unit] =
      stream.pull.uncons.flatMap {
        case Some((head, tail)) =>
          val chunkSlice = head.toArraySlice
          feeder.feedInput(chunkSlice.values, chunkSlice.offset, chunkSlice.offset + chunkSlice.length)

          def processChunk(
              offset: Int,
              pending: Chain[Chunk[Byte]],
              state: CutResult.Continue[S]
          ): Pull[F, A, Unit] =
            computeCut(state) match
              case CutResult.Done(at, acc) =>
                val slice = head.drop(offset).take(at.toInt)
                decoder.build(acc, pending :+ slice) match
                  case Right(response) =>
                    Pull.output1(response) >> processChunk(offset + at.toInt, Chain.empty, initialState)
                  case Left(error) => Pull.raiseError[F](error)
              case cont: CutResult.Continue[S] =>
                val remaining = head.drop(offset)
                go(tail, if remaining.isEmpty then pending else pending :+ remaining, cont)
              case CutResult.TopLevelArray(at) =>
                processChunk(offset + at.toInt, Chain.empty, initialState)

          processChunk(0, pending, state)

        case None =>
          if state == initialState
          then Pull.done
          else Pull.raiseError(JsonException("invalid wire response stream: finished mid-object"))
      }

    stream => go(stream, Chain.empty, initialState).stream
