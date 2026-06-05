// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import lobster.WireRequest

enum HealthCheckActionDesc:
  case CheckHttp(path: String)
  case CheckJrpc(request: WireRequest)
  // WS backends: open a temporary WS connection, send `request`, await one response, close.
  case CheckJrpcWs(request: WireRequest)
