// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
export lobster.response.ResponseStream
export lobster.response.ResponseStream.ifResponse
export lobster.response.ResponseStream.respond
export lobster.response.ResponseStream.thenRespond

trait Remote:
  def apply(req: RPCRequest): ResponseStream
  private[lobster] def applyObserved(req: RPCRequest)(observe: ResponseStream.Completion => IO[Unit]): ResponseStream =
    apply(req).observeCompleted(observe)

  def healthCheck: Check
  def dependencies: Map[String, Remote] = Map.empty

object Remote:
  def unavailable(body: RequestBody): ResponseStream =
    val error = JrpcErrors.internalError("No remote available")
    ResponseStream.errors(body.toList.map(_.id), error)
