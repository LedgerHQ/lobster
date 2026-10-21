// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import "list"

// The whole config: the nodes you talk to, the URL paths that expose them,
// and the server settings (ports, log level, telemetry...).

#RpcErrorLog: {
	method: string
}

// At least one of `httpPath` / `wsPath` must be set — enforced by the interpreter;
// a structural CUE disjunction would not survive `cue export`.
#Frontend: {
	httpPath?:    string
	wsPath?:      string
	remote:       #Remote
	logRpcError?: #RpcErrorLog
}

#Topology: {
	backends: {[Name=string]: #Remote}
	frontends: {[Name=string]: #Frontend}

	// Referential integrity tests
	_backendNames: close({for k, _ in backends {(k): _}})
	_refs: list.Concat([
		list.Concat([for _, b in backends {(_#refsIn & {in: b}).out}]),
		list.Concat([for _, f in frontends {(_#refsIn & {in: f.remote}).out}]),
	])
	_refExistence: _backendNames & {for r in _refs {(r): _}}
}

// Global memory budget shared by every #Cache node (per-node TTL lives on #Cache).
#CacheBudget: {
	maxBytes: int & >0
}

// Limits of the WebSocket ingress, shared by every frontend with a `wsPath`.
// A client over `maxClients` is closed with 1013; a client that does not read
// its frames within `slowClientTimeout` is closed with 1008.
#WsServer: {
	maxClients?:           int & >0
	maxInFlightPerClient?: int & >0
	outboundQueueSize?:    int & >0
	slowClientTimeout?:    #Duration
	pingInterval?:         #Duration
}

// Root config; only `remote` is required, the rest fall back to Scala defaults.
#LobsterConfig: {
	remote:                #Topology
	host?:                 #Host
	port?:                 #Port
	adminHost?:            #Host
	adminPort?:            #Port
	log?:                  #LogLevel
	telemetry?:            #Telemetry
	telemetryServiceName?: string
	parsing?:              #ParserMode
	cache?:                #CacheBudget
	maxIncomingBatchSize?: int & >0
	ws?:                   #WsServer
}

// Referential integrity tests
_#refsIn: {
	in: _
	out: [...string]
	if (in & string) != _|_ {out: [in]}
	if (in & string) == _|_ {
		_kids: list.Concat([
			[if (in.remote & _) != _|_ {in.remote}],
			[if (in.primary & _) != _|_ {in.primary}],
			[if (in.fallback & _) != _|_ {in.fallback}],
			[if (in.default & _) != _|_ {in.default}],
			[if (in.remotes & _) != _|_ for e in in.remotes {e.remote}],
		])
		out: list.Concat([for k in _kids {(_#refsIn & {in: k}).out}])
	}
}
