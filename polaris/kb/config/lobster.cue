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

	// Referential integrity tests
	_backendNames: close({for k, _ in backends {(k): _}})
	_refs: [
		for _, b in backends for r in (_#refsIn & {in: b}).out {r},
		for _, f in frontends for r in (_#refsIn & {in: f.remote}).out {r},
	]
	_refExistence: _backendNames & {for r in _refs {(r): _}}
}

// Response cache, with the same shape as eRPC's `evmJsonRpcCache`: `connectors` say where responses
// are stored, `policies` say which responses and for how long. A #Cache node says where in the
// topology the policies apply.
#CacheConfig: {
	// Name of the chain, such as `evm:1`. Required with a `postgresql` connector: it separates the
	// entries of Lobster instances that share a database.
	network?:    string & !=""
	connectors?: [...#CacheConnector]
	policies?:   [...#CachePolicy]
}

#CacheDriver: "memory" | "postgresql"

// `id` defaults to `cache-<driver>`. The `postgresql` driver needs its `postgresql` table.
#CacheConnector: {
	id?:         string & !=""
	driver:      #CacheDriver
	memory?:     #MemoryConnector
	postgresql?: #PostgresqlConnector
}

#MemoryConnector: {
	maxTotalSize?: #ByteSize
}

// Without a password in `connectionUri`, Lobster reads `PGPASSWORD`.
// `skipSchemaSetup` is for a role that cannot create the table: Lobster does not delete expired rows either.
#PostgresqlConnector: {
	connectionUri:    string & !=""
	table?:           =~"^[A-Za-z_][A-Za-z0-9_]{0,47}$"
	minConns?:        int & >=0
	maxConns?:        int & >=1
	initTimeout?:     #Duration
	getTimeout?:      #Duration
	setTimeout?:      #Duration
	skipSchemaSetup?: bool
}

#CacheEmptyMode: "ignore" | "allow" | "only"
#CacheAppliesTo: "both" | "get" | "set"

// `methods` and the texts of `params` are regexes that match the whole text, as in #MethodFilter.
// Without `ttl`, or with `0s`, an entry does not expire.
#CachePolicy: {
	connector:    string & !=""
	methods?:     [...string]
	params?:      [...]
	empty?:       #CacheEmptyMode
	appliesTo?:   #CacheAppliesTo
	minItemSize?: #ByteSize
	maxItemSize?: #ByteSize
	ttl?:         #Duration
}

// Units are powers of 1024.
#ByteSize: =~"(?i)^\\s*[0-9]+\\s*(B|KB|MB|GB)?\\s*$"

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
	cache?:                       #CacheConfig
	maxIncomingBatchSize?:        int & >0
	userAgents?:                  [...#UserAgent]
	sampler?:                     #SamplerConfig
}

// Referential integrity tests
_#refsIn: {
	in:  _
	out: [...string]
	if (in & string) != _|_ {out: [in]}
	if (in & string) == _|_ {
		_kids: [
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
		out: [for k in _kids for r in (_#refsIn & {in: k}).out {r}]
	}
}
