// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import fs2.Chunk
import io.circe.Json
import io.circe.syntax.*
import lobster.circe.given

final case class IDContext(value: RequestID, from: Int, to: Int)

enum ResponseFrame:
  case Header(chunk: Chunk[Byte])
  case Body(chunk: Chunk[Byte])
  case BodyEnd(chunk: Chunk[Byte], id: Option[IDContext], metadata: Option[Chunk[Byte]] = None)
  case Error(
      id: RequestID,
      raw: Chunk[Byte],
      lobsterErrorMessage: Option[String] = None // Only used for lobster errors
  ) // Error should be send for the whole object, can't be used along Header, Body, ...

  def isError: Boolean = this match
    case _: Error => true
    case _        => false

  def bytes: Chunk[Byte] = this match
    case Header(chunk)        => chunk
    case Body(chunk)          => chunk
    case BodyEnd(chunk, _, _) => chunk
    case Error(_, raw, _)     => raw

  def byteSize: Int = bytes.size

object ResponseFrame:

  def lobsterErrorResponse(id: RequestID, error: JrpcError): ResponseFrame.Error =
    val idJson = id match
      case RequestID.Num(v) => Json.fromInt(v)
      case RequestID.Txt(v) => Json.fromString(v)
    val json = Json.obj("jsonrpc" -> Json.fromString("2.0"), "id" -> idJson, "error" -> error.asJson)
    ResponseFrame.Error(id, Chunk.array(json.noSpaces.getBytes("UTF-8")), lobsterErrorMessage = Some(error.message))
