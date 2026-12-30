// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

/**
 * Answers every request with `-32601 Method not found`, without a call to a node.
 *
 * As the `default` of a `Switch`, it allows only the methods of the switch branches. The error is
 * a [[ErrorSource.Policy]], neither a node error nor a Lobster failure: it is logged at debug level only.
 */
object Deny extends Remote:

  override def apply(req: RPCRequest): ResponseStream = refuse(req.body.toList)

  def refuse(wires: List[WireRequest]): ResponseStream =
    ResponseStream.concat(wires.map { wire =>
      val error = JrpcErrors.methodNotFound(s"Method not found: ${wire.method.value}")
      ResponseStream.errors(List(wire.id), error, ErrorSource.Policy)
    })

  override def healthCheck: Check = Check.always
