// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import fs2.Stream

/**
 * Answers every request with `-32601 Method not found`, without a call to a node.
 *
 * As the `default` of a `Switch`, it allows only the methods of the switch branches. The error is
 * a [[ErrorSource.Policy]], neither a node error nor a Lobster failure: it is logged at debug level only.
 */
object Deny extends Remote:

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] = refuse(req.body.toList)

  def refuse(wires: List[WireRequest]): Stream[IO, ResponseFrame] =
    Stream.emits(wires).map { wire =>
      val error = JrpcErrors.methodNotFound(s"Method not found: ${wire.method.value}")
      ResponseFrame.policyErrorResponse(wire.id, error)
    }

  override def healthCheck: Check = Check.always
