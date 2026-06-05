// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import org.http4s.Uri

case class FrontendRpcErrorLogDesc(method: String)

// A frontend is exposed on an HTTP `httpPath`, a WebSocket `wsPath`, or both.
// At least one must be set (enforced at construction).
case class FrontendDesc(
    httpPath: Option[Uri.Path] = None,
    remote: RemoteDesc,
    logRpcError: Option[FrontendRpcErrorLogDesc] = None,
    wsPath: Option[Uri.Path] = None
):
  require(httpPath.isDefined || wsPath.isDefined, "A frontend must define at least one of httpPath / wsPath")

object FrontendDesc:
  // HTTP-only convenience constructor used throughout the tests.
  def apply(httpPath: Uri.Path, remote: RemoteDesc): FrontendDesc =
    new FrontendDesc(Some(httpPath), remote)

case class TopologyDesc(
    backends: Map[String, RemoteDesc],
    frontends: Map[String, FrontendDesc]
)
