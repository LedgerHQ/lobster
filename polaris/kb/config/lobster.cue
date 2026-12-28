// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package config

// The whole config: the nodes you talk to, the URL paths that expose them,
// and the server settings (ports, log level, telemetry...).

#RpcErrorLog: {
	method: string
}

// At least one of `httpPath` / `wsPath` must be set — enforced by the interpreter;
// a structural CUE disjunction would not survive `cue export`.
#Frontend: {
	httpPath?:       string
	wsPath?:         string
	remote:          #Remote
	logRpcError?:    #RpcErrorLog
	exposeMetadata?: bool
}

#Topology: {
	backends:  {[string]: #Remote}
	frontends: {[string]: #Frontend}
	// Where #Cache nodes keep responses, when it is not in memory.
	stores?: {[string]: #Store}

	// Referential integrity tests
	_backendNames: close({for k, _ in backends {(k): _}})
	_refs: [
		for _, b in backends for r in (_#refsIn & {in: b}).out {r},
		for _, f in frontends for r in (_#refsIn & {in: f.remote}).out {r},
	]
	_refExistence: _backendNames & {for r in _refs {(r): _}}
	_storeNames:   close({if stores != _|_ for k, _ in stores {(k): _}})
	_storeRefs: [
		for _, b in backends for s in (_#storesIn & {in: b}).out {s},
		for _, f in frontends for s in (_#storesIn & {in: f.remote}).out {s},
	]
	_storeExistence: _storeNames & {for s in _storeRefs {(s): _}}
}

// Keeps responses in a Postgres table, shared by every Lobster instance that uses it. `network` names the
// chain, such as `evm:1`: it separates the entries of the chains that share a table. Without a password in
// `connectionUri`, Lobster reads `PGPASSWORD`. `skipSchemaSetup` is for a role that cannot create the table:
// Lobster does not delete rows either. Over `maxBytes`, Lobster deletes the oldest responses.
#PostgresqlStore: {
	type:             "Postgresql"
	connectionUri:    string & !=""
	network:          string & !=""
	table?:           =~"^[A-Za-z_][A-Za-z0-9_]{0,47}$"
	minConns?:        int & >=0
	maxConns?:        int & >=1
	maxBytes?:        int & >=1
	initTimeout?:     #Duration
	getTimeout?:      #Duration
	setTimeout?:      #Duration
	skipSchemaSetup?: bool
}

// Discriminated by `type`.
#Store: #PostgresqlStore

// Global memory budget shared by every #Cache node without a `store` (per-node TTL lives on #Cache).
#CacheBudget: {
	maxBytes: int & >0
}

// A client name for the `user_agent.name` attribute. The `userAgents` list is tested in order and
// the first match wins. `pattern` is a regex searched in the raw `User-Agent`: anchor it with `^`,
// use `(?i)` to ignore case.
#UserAgent: {
	name:    =~"^[a-z0-9][a-z0-9._-]*$" & !="unknown" & !="other"
	pattern: string
}

// Opt-in admin RPC deduplication sampler (`GET /admin/rpc-sample` on `adminPort`).
// Disabled when omitted. `salt` is typically expanded from a shared secret env var (`${...}`).
#SamplerConfig: {
	salt:         string & !=""
	maxDuration?: #Duration
}

// Root config; only `remote` is required, the rest fall back to Scala defaults.
#LobsterConfig: {
	remote:                       #Topology
	host?:                        #Host
	port?:                        #Port
	adminHost?:                   #Host
	adminPort?:                   #Port
	log?:                         #LogLevel
	telemetry?:                   #Telemetry
	telemetryServiceName?:        string
	parsing?:                     #ParserMode
	tempFfPreserveRequestIdType?: bool
	cache?:                       #CacheBudget
	maxIncomingBatchSize?:        int & >0
	userAgents?:                  [...#UserAgent]
	sampler?:                     #SamplerConfig
}

// Referential integrity tests
_#childrenOf: {
	in: _
	out: [
		if (in.remote & _) != _|_ {in.remote},
		if (in.primary & _) != _|_ {in.primary},
		if (in.fallback & _) != _|_ {in.fallback},
		if (in.default & _) != _|_ {in.default},
		if (in.remotes & _) != _|_ for e in in.remotes {
			if (e & string) != _|_ {e}
			if (e & string) == _|_ && (e.type & string) != _|_ {e}
			if (e & string) == _|_ && (e.type & string) == _|_ {e.remote}
		},
	]
}

_#refsIn: {
	in:  _
	out: [...string]
	if (in & string) != _|_ {out: [in]}
	if (in & string) == _|_ {
		out: [for k in (_#childrenOf & {"in": in}).out for r in (_#refsIn & {in: k}).out {r}]
	}
}

// Stores named by a remote and by the remotes declared inside it.
_#storesIn: {
	in:  _
	out: [...string]
	if (in & string) != _|_ {out: []}
	if (in & string) == _|_ {
		out: [
			if (in.store & string) != _|_ {in.store},
			for k in (_#childrenOf & {"in": in}).out for s in (_#storesIn & {in: k}).out {s},
		]
	}
}
