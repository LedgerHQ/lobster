// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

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
}

// Global memory budget shared by every #Cache node (per-node TTL lives on #Cache).
#CacheBudget: {
	maxBytes: int & >0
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
}
