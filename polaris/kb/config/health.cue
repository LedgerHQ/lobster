// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package config

// How Lobster decides if a node is up: always on/off, or a repeated check.

#WireRequest: {
	id:       #RequestID
	method:   #RpcMethod
	params?:  _
	jsonrpc?: string
}

#CheckHttp:   {type: "CheckHttp", path: string}
#CheckJrpc:   {type: "CheckJrpc", request: #WireRequest}
#CheckJrpcWs: {type: "CheckJrpcWs"}

#HealthCheckAction: #CheckHttp | #CheckJrpc | #CheckJrpcWs

#AlwaysEnabled:  {type: "AlwaysEnabled"}
#AlwaysDisabled: {type: "AlwaysDisabled"}
#Periodic:       {type: "Periodic", action: #HealthCheckAction, period: #Duration}

#HealthCheck: #AlwaysEnabled | #AlwaysDisabled | #Periodic
