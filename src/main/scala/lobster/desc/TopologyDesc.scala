// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import org.http4s.Uri

case class FrontendDesc(
    path: Uri.Path,
    remote: RemoteDesc,
    logErroredRpcMethodPattern: List[String] = Nil
)

case class TopologyDesc(
    backends: Map[String, RemoteDesc],
    frontends: Map[String, FrontendDesc]
)
