// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.effect.IO
import fs2.Stream
import lobster.*

class Rewrite(parent: Remote, mapping: Map[RpcMethod, RpcMethod]) extends Remote {
  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    if req.body.values.exists(r => mapping.contains(r.method)) then
      val rewritten =
        req.body.copy(
          values = req.body.values.map(r => r.copy(method = mapping.getOrElse(r.method, r.method))),
          rawBytes = None
        )
      parent(req.copy(body = rewritten))
    else parent(req)

  override def healthCheck: Check = parent.healthCheck

  override def dependencies: Map[String, Remote] =
    mapping.map((oldValue, newValue) => s"${oldValue.value} => ${newValue.value}" -> parent)
}
