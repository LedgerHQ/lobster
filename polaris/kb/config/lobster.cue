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
	httpPath?:    string
	wsPath?:      string
	remote:       #Remote
	logRpcError?: #RpcErrorLog
}

#Topology: {
	// Only backend definitions have a key to use as the default name. Keep string references unchanged.
	backends:  {[string]~(Key,_): #Ref | (#Remote & {name: *Key | string})}
	frontends: {[string]: #Frontend}
	stores?:   {[string]: #Store}

	// Referential integrity tests
	_backendNames: close({for k, _ in backends {(k): _}})
	_refs: [
		for _, b in backends for r in (_#refsIn & {in: b}).out {r},
		for _, f in frontends for r in (_#refsIn & {in: f.remote}).out {r},
	]
	_refExistence: _backendNames & {for r in _refs {(r): _}}
	_storeNames:   close({if (stores & _) != _|_ {for k, _ in stores {(k): _}}})
	_storeExistence: _storeNames & {
		for _, b in backends for r in (_#refsIn & {in: b}).stores {(r): _}
		for _, f in frontends for r in (_#refsIn & {in: f.remote}).stores {(r): _}
	}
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
	remote:                  #Topology
	host?:                   #Host
	port?:                   #Port
	adminHost?:              #Host
	adminPort?:              #Port
	log?:                    #LogLevel
	telemetry?:              #Telemetry
	telemetryServiceName?:   string
	parsing?:                #ParserMode
	maxIncomingBatchSize?:   int & >0
	maxResponseBufferBytes?: int32 & >0
	exposeUpstreamHeader?:   bool
	userAgents?:             [...#UserAgent]
	sampler?:                #SamplerConfig
}

// Referential integrity tests
_#refsIn: {
	in:     _
	out:    [...string]
	stores: [...string]
	if (in & string) != _|_ {out: [in], stores: []}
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
		stores: [
			if (in.store & _) != _|_ {in.store},
			for k in _kids for r in (_#refsIn & {in: k}).stores {r},
		]
	}
}
