// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import fs2.Chunk
import io.circe.Json
import io.circe.syntax.*
import lobster.circe.given

enum ResponseFrame:
  case Header(chunk: Chunk[Byte])
  case Body(chunk: Chunk[Byte])
  case BodyEnd(chunk: Chunk[Byte], id: Option[RequestID])
  case Error(
      id: RequestID,
      raw: Chunk[Byte],
      lobsterErrorMessage: Option[String] = None // Only used for lobster errors
  ) // Error should be send for the whole object, can't be used along Header, Body, ...

  def byteSize: Int = this match
    case Header(chunk)     => chunk.size
    case Body(chunk)       => chunk.size
    case BodyEnd(chunk, _) => chunk.size
    case Error(_, raw, _)  => raw.size

object ResponseFrame:

  def lobsterErrorResponse(id: RequestID, error: JrpcError): ResponseFrame.Error =
    val idJson = id match
      case RequestID.Num(v) => Json.fromInt(v)
      case RequestID.Txt(v) => Json.fromString(v)
    val json = Json.obj("jsonrpc" -> Json.fromString("2.0"), "id" -> idJson, "error" -> error.asJson)
    ResponseFrame.Error(id, Chunk.array(json.noSpaces.getBytes("UTF-8")), lobsterErrorMessage = Some(error.message))
