// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import lobster.WireRequest

enum HealthCheckActionDesc:
  case CheckHttp(path: String)
  case CheckJrpc(request: WireRequest)
  case CheckJrpcWs(request: WireRequest)
