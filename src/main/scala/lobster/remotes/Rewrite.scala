// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.effect.IO
import fs2.Stream
import lobster.*

class Rewrite(parent: Remote, mapping: Map[RpcMethod, RpcMethod]) extends Remote {
  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    val rewritten =
      req.body.copy(
        values = req.body.values.map(r => r.copy(method = mapping.getOrElse(r.method, r.method))),
        rawBytes = None
      )
    parent(req.copy(body = rewritten))

  override def healthCheck: Check = parent.healthCheck

  override def dependencies: Map[String, Remote] =
    mapping.map((oldValue, newValue) => s"${oldValue.value} => ${newValue.value}" -> parent)
}
