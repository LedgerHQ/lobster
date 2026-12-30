// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import io.circe.Json

final case class JrpcError(code: Int, message: String, data: Option[Json])

object JrpcErrors:

  // Standard JSON-RPC 2.0 codes
  val ParseError     = -32700
  val InvalidRequest = -32600
  val MethodNotFound = -32601
  val InvalidParams  = -32602
  val InternalError  = -32603

  // Lobster-specific codes
  val RateLimitExhausted = -32005

  def parseError(message: String): JrpcError =
    JrpcError(ParseError, message, None)

  def invalidRequest(message: String): JrpcError =
    JrpcError(InvalidRequest, message, None)

  def methodNotFound(message: String): JrpcError =
    JrpcError(MethodNotFound, message, None)

  def invalidParams(message: String): JrpcError =
    JrpcError(InvalidParams, message, None)

  def internalError(message: String, data: Option[Json] = None): JrpcError =
    JrpcError(InternalError, message, data)

  def rateLimitExhausted(data: Json): JrpcError =
    JrpcError(RateLimitExhausted, "Lobster rate limit exhausted", Some(data))
