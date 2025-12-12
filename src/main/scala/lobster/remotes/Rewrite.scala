// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.effect.IO
import lobster.*

class Rewrite(parent: Remote, mapping: Map[String, String]) extends Remote {
  override def apply(req: HttpRequest): IO[RouteResult] =
    val rewritten =
      req.body.copy(values = req.body.values.map(req => req.copy(method = mapping.getOrElse(req.method, req.method))))
    parent(req.copy(body = rewritten))

  override def healthCheck: IO[Boolean] = parent.healthCheck

  override def dependencies: Map[String, Remote] =
    mapping.map((oldValue, newValue) => s"$oldValue => $newValue" -> parent)
}

object Rewrite:
  def create(parent: Remote, mapping: Map[String, String]): Remote =
    Rewrite(parent, mapping)
