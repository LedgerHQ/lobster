// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import fs2.Chunk
import io.circe.Json
import io.circe.syntax.*
import lobster.circe.given

final case class IDContext(value: RequestID, from: Int, to: Int)

// Where an error response comes from. The logs depend on it.
enum ErrorSource:
  case Node                     // the node answered with an error
  case Lobster(message: String) // Lobster failed: timeout, node unreachable, ...
  case Policy                   // Lobster refused the method on purpose: Deny, MethodFilter

final case class ErrorContext(
    source: ErrorSource,
    code: Option[Int] = None,
    message: Option[String] = None
)

enum ResponseFrame:
  case Header(chunk: Chunk[Byte])
  case Body(chunk: Chunk[Byte])
  case BodyEnd(chunk: Chunk[Byte], id: Option[IDContext], metadata: Option[Chunk[Byte]] = None)
  case ErrorHeader(chunk: Chunk[Byte], error: ErrorContext)
  case ErrorBody(chunk: Chunk[Byte], error: ErrorContext)
  case ErrorBodyEnd(chunk: Chunk[Byte], id: Option[IDContext], error: ErrorContext)

  def isError: Boolean = this match
    case _: ErrorHeader | _: ErrorBody | _: ErrorBodyEnd => true
    case _                                               => false

  def bytes: Chunk[Byte] = this match
    case Header(chunk)             => chunk
    case Body(chunk)               => chunk
    case BodyEnd(chunk, _, _)      => chunk
    case ErrorHeader(chunk, _)     => chunk
    case ErrorBody(chunk, _)       => chunk
    case ErrorBodyEnd(chunk, _, _) => chunk

  def byteSize: Int = bytes.size

object ResponseFrame:

  def lobsterErrorResponse(id: RequestID, error: JrpcError): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.Lobster(error.message))

  def policyErrorResponse(id: RequestID, error: JrpcError): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.Policy)

  private def errorResponse(id: RequestID, error: JrpcError, source: ErrorSource): ResponseFrame.ErrorBodyEnd =
    val idJson = id match
      case RequestID.Num(v) => Json.fromInt(v)
      case RequestID.Txt(v) => Json.fromString(v)
    val json = Json.obj("jsonrpc" -> Json.fromString("2.0"), "id" -> idJson, "error" -> error.asJson)
    ResponseFrame.ErrorBodyEnd(
      Chunk.array(json.noSpaces.getBytes("UTF-8")),
      Some(IDContext(id, 0, 0)),
      ErrorContext(source, Some(error.code), Some(error.message))
    )
