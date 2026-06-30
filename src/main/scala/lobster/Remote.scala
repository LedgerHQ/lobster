// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import fs2.Stream

trait Remote:
  def apply(req: RPCRequest): Stream[IO, ResponseFrame]
  def healthCheck: Check
  def dependencies: Map[String, Remote] = Map.empty

object Remote:
  def unavailable(body: RequestBody): Stream[IO, ResponseFrame] =
    val error = JrpcErrors.internalError("No remote available")
    Stream.emits(body.toList).map(req => ResponseFrame.lobsterErrorResponse(req.id, error))
