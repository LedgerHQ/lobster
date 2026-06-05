// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

// How Lobster decides if a node is up: always on/off, or a repeated check.

#WireRequest: {
	id:       #RequestID
	method:   #RpcMethod
	params?:  _
	jsonrpc?: string
}

#HealthCheckAction:
	{type: "CheckHttp", path: string} |
	{type: "CheckJrpc", request: #WireRequest} |
	{type: "CheckJrpcWs", request: #WireRequest}

#HealthCheck:
	{type: "AlwaysEnabled"} |
	{type: "AlwaysDisabled"} |
	{type: "Periodic", action: #HealthCheckAction, period: #Duration}
