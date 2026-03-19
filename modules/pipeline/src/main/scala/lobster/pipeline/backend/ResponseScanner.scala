package lobster.pipeline.backend

import cats.data.Chain
import cats.effect.IO
import com.fasterxml.jackson.core.JsonToken
import fs2.Chunk
import fs2.Pipe
import fs2.data.json.JsonException
import lobster.RequestID
import lobster.jsonrpc.scanner.JsonObjectDecoder
import lobster.jsonrpc.scanner.JsonTokenReader
import lobster.jsonrpc.scanner.NonBlockingJsonScanner

object ResponseScanner:

  private case class LazyResponseAcc(
      id: RequestID = RequestID.Num(0),
      errored: Boolean = false,
      errorSeen: Boolean = false
  )

  private given JsonObjectDecoder[LazyResponseAcc, LazyResponse] with

    def initAccumulator(): LazyResponseAcc = LazyResponseAcc()

    def handleJsonMember(
        acc: LazyResponseAcc,
        key: String,
        valueType: JsonToken,
        valueReader: JsonTokenReader
    ): LazyResponseAcc =
      import JsonToken.*
      key match
        case "id" =>
          val id = valueType match
            case VALUE_NUMBER_INT => RequestID.Num(valueReader.readInt)
            case VALUE_STRING     => RequestID.Txt(valueReader.readString)
            case _                => acc.id
          acc.copy(id = id)
        case "error" =>
          acc.copy(errored = valueType != VALUE_NULL, errorSeen = true)
        case "result" =>
          if !acc.errorSeen then acc.copy(errored = valueType == VALUE_NULL)
          else acc
        case _ => acc

    def build(acc: LazyResponseAcc, rawBytes: Chain[Chunk[Byte]]): Either[JsonException, LazyResponse] =
      Right(LazyResponse(errored = acc.errored, id = acc.id, raw = rawBytes))

  val scan: Pipe[IO, Byte, LazyResponse] =
    NonBlockingJsonScanner.pipe[IO, LazyResponseAcc, LazyResponse]
