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
  case Node                                       // the node answered with an error
  case EmptyResult                                // the node answered with result: null (and no error object)
  case UpstreamHttp(status: Int, message: String) // the upstream returned a non-2xx HTTP status (e.g. 429, 502, 503)
  case Transport(message: String)                 // connection refused, timeout, TCP reset, ...
  case Lobster(message: String)                   // Lobster internal failure
  case Policy                                     // Lobster refused the method on purpose: Deny, MethodFilter

final case class ErrorContext(
    source: ErrorSource,
    code: Option[Int] = None,
    message: Option[String] = None
)

object ErrorContext:
  /**
   * Default upstream failure classifier: HTTP 429, HTTP 5xx, and transport errors.
   */
  val isUpstreamFailure: ErrorContext => Boolean = failurePredicate()

  /**
   * Builds a failure classifier treating HTTP 429, HTTP 5xx (excluding `nonErrorHttpStatusCodes`),
   * transport errors, and JSON-RPC errors matching `jrpcErrorCodes` as failures.
   *
   * Other 4xx statuses (e.g. 400, 401, 403) are not treated as failures by default (matching Envoy
   * and Linkerd defaults where non-429 4xx responses are considered client errors) unless their
   * JSON-RPC error code is listed in `jrpcErrorCodes`.
   */
  def failurePredicate(
      nonErrorHttpStatusCodes: Set[Int] = Set.empty,
      jrpcErrorCodes: Set[Int] = Set.empty
  ): ErrorContext => Boolean =
    err =>
      err.source match
        case ErrorSource.UpstreamHttp(status, _) =>
          ((status == 429 || status >= 500) && !nonErrorHttpStatusCodes.contains(status)) ||
          err.code.exists(jrpcErrorCodes.contains)
        case _: ErrorSource.Transport =>
          true
        case ErrorSource.Node =>
          err.code.exists(jrpcErrorCodes.contains)
        case _ =>
          false

enum ResponseFrame:
  case Header(chunk: Chunk[Byte], id: Option[IDContext] = None)
  case Body(chunk: Chunk[Byte])
  case BodyEnd(chunk: Chunk[Byte], id: Option[IDContext], metadata: Option[Chunk[Byte]] = None)
  case ErrorHeader(chunk: Chunk[Byte], error: ErrorContext)
  case ErrorBody(chunk: Chunk[Byte], error: ErrorContext)
  case ErrorBodyEnd(chunk: Chunk[Byte], id: Option[IDContext], error: ErrorContext)

  def isError: Boolean = this match
    case _: ErrorHeader | _: ErrorBody | _: ErrorBodyEnd => true
    case _                                               => false

  def bytes: Chunk[Byte] = this match
    case Header(chunk, _)          => chunk
    case Body(chunk)               => chunk
    case BodyEnd(chunk, _, _)      => chunk
    case ErrorHeader(chunk, _)     => chunk
    case ErrorBody(chunk, _)       => chunk
    case ErrorBodyEnd(chunk, _, _) => chunk

  def byteSize: Int = bytes.size

object ResponseFrame:

  def lobsterErrorResponse(id: RequestID, error: JrpcError): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.Lobster(error.message))

  def upstreamHttpErrorResponse(
      id: RequestID,
      error: JrpcError,
      status: Int,
      message: String
  ): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.UpstreamHttp(status, message))

  def transportErrorResponse(id: RequestID, error: JrpcError, message: String): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.Transport(message))

  def policyErrorResponse(id: RequestID, error: JrpcError): ResponseFrame.ErrorBodyEnd =
    errorResponse(id, error, ErrorSource.Policy)

  def spliceId(chunk: Chunk[Byte], from: Int, to: Int, id: RequestID): (Chunk[Byte], IDContext) =
    val newId = id match
      case RequestID.Num(v) => s""""id":$v""".getBytes("UTF-8")
      case RequestID.Txt(v) => s""""id":${Json.fromString(v).noSpaces}""".getBytes("UTF-8")
    val patched = chunk.take(from) ++ Chunk.array(newId) ++ chunk.drop(to)
    (patched, IDContext(id, from, from + newId.length))

  /**
   * Builds a response from raw JSON bytes by splicing `id` at the recorded `"id":value` byte
   * `bounds`, without re-parsing the payload.
   */
  def withId(
      bytes: Array[Byte],
      bounds: (Int, Int),
      id: RequestID,
      metadata: Option[Chunk[Byte]] = None
  ): Chunk[ResponseFrame] =
    val (patched, ctx) = spliceId(Chunk.array(bytes), bounds._1, bounds._2, id)
    Chunk(ResponseFrame.Header(Chunk.empty), ResponseFrame.BodyEnd(patched, Some(ctx), metadata))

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
