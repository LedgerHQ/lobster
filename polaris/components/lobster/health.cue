// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

// How Lobster decides if a node is up: always on/off, or a repeated check.

#WireRequest: {
	id:     int | string
	method: #RpcMethod
}

#HealthCheckAction:
	{type: "CheckHttp", path: string} |
	{type: "CheckJrpc", request: #WireRequest}

#HealthCheck:
	{type: "AlwaysEnabled"} |
	{type: "AlwaysDisabled"} |
	{type: "Periodic", action: #HealthCheckAction, period: #Duration}
