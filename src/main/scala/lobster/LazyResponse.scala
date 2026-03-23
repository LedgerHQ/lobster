// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.data.Chain
import cats.effect.IO
import fs2.Chunk
import fs2.Pipe
import io.circe.Json
import io.circe.syntax.*
import lobster.circe.given
import lobster.jsonrpc.scanner.JsonObjectDecoder
import lobster.jsonrpc.scanner.JsonTokenReader
import lobster.jsonrpc.scanner.NonBlockingJsonScanner
import tools.jackson.core.JsonToken

/**
 * A single JSON-RPC response as raw bytes, either zero-copy scanned from a backend stream
 * or synthesized (e.g. for error injection).
 */
case class LazyResponse(errored: Boolean, id: RequestID, raw: Chain[Chunk[Byte]])

object LazyResponse:

  private case class Acc(
      id: RequestID = RequestID.Num(0),
      idSeen: Boolean = false,
      errored: Boolean = false,
      errorOrResultSeen: Boolean = false,
      errorSeen: Boolean = false
  )

  private given JsonObjectDecoder[Acc, LazyResponse] with

    def initAccumulator(): Acc = Acc()

    def handleJsonMember(acc: Acc, key: String, valueType: JsonToken, valueReader: JsonTokenReader): Acc =
      import JsonToken.*
      key match
        case "id" =>
          val id = valueType match
            case VALUE_NUMBER_INT => RequestID.Num(valueReader.readInt)
            case VALUE_STRING     => RequestID.Txt(valueReader.readString)
            case _                => acc.id
          acc.copy(id = id, idSeen = true)
        case "error" =>
          acc.copy(errored = valueType != VALUE_NULL, errorOrResultSeen = true, errorSeen = true)
        case "result" =>
          if !acc.errorSeen then acc.copy(errored = valueType == VALUE_NULL, errorOrResultSeen = true)
          else acc
        case _ => acc

    def build(acc: Acc, rawBytes: Chain[Chunk[Byte]]): LazyResponse =
      if !acc.idSeen then errorResponse(acc.id, JrpcError(-32603, "invalid wire response: id missing", None))
      else if !acc.errorOrResultSeen then
        errorResponse(acc.id, JrpcError(-32603, "invalid wire response: no result and/or no error", None))
      else LazyResponse(errored = acc.errored, id = acc.id, raw = rawBytes)

  /**
   * fs2 pipe: byte stream → stream of zero-copy [[LazyResponse]] objects.
   */
  def scan: Pipe[IO, Byte, LazyResponse] = NonBlockingJsonScanner.pipe[IO, Acc, LazyResponse]

  /**
   * Builds an error response for the given request id.
   */
  def errorResponse(id: RequestID, error: JrpcError): LazyResponse =
    val idJson = id match
      case RequestID.Num(v) => Json.fromInt(v)
      case RequestID.Txt(v) => Json.fromString(v)
    val json = Json.obj("jsonrpc" -> Json.fromString("2.0"), "id" -> idJson, "error" -> error.asJson)
    LazyResponse(errored = true, id = id, raw = Chain(Chunk.array(json.noSpaces.getBytes("UTF-8"))))
