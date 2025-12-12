// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import org.http4s.Uri

case class FrontendDesc(
    path: Uri.Path,
    remote: RemoteDesc
)

enum TopologyDesc:
  case Simple(refs: Map[String, RemoteDesc], root: RemoteDesc)
  case Multi(backends: Map[String, RemoteDesc], frontends: Map[String, FrontendDesc])
