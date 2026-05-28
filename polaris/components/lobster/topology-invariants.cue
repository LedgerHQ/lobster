@experiment(try)

// Lobster topology — invariants + their supporting types.
//
// These have NO Scala counterpart in the Remote algebra (topology-types.cue) —
// they exist only to express and mechanically check the §4 capability rules of
// docs/2026-W22-websocket-phase2-design.md. The worked traces that exercise them
// live in topology-example.cue.
//
// Invariants:
//   I1. requiresWs                          => terminal.kind == "WsRemote"
//   I2. requiresWs                          => "Cached" ∉ pathKinds
//   I3. requiresWs && "Failover" ∈ pathKinds => terminal.kind == "WsRemote"
//
// `cue vet -c` rejects any trace that violates these.
package lobster

import "list"

// ─── Trace-support types ────────────────────────────────────────────────────────

// A routed JSON-RPC request (the trace input).
#WireRequest: {
	id:     string | int
	method: string
	queryParams?: {[string]: string}
}

// A topology terminal — either HTTP or WS.
#Endpoint: #HttpRemote | #WsRemote

// Phase delineation — documentation of which kinds Phase 2 adds.
phase1RemoteKinds: [
	"HttpRemote",
	"LoadBalancer",
	"Failover",
	"Fallback",
	"Switch",
	"QueryParamSwitch",
	"Rewrite",
	"Instrumented",
	"Cached",
]

phase2AddedKinds: [
	"WsRemote", // subscription failover reuses #Failover, no new combinator
]

// ─── Trace schema — mechanised invariants ───────────────────────────────────────

// A #Trace asserts "this request reaches this terminal endpoint via this path".
// The `if` blocks are the §4 capability rules as unification constraints.
#Trace: T={
	name:        string
	description: string
	topology:    #Remote
	request:     #WireRequest
	path: [...string] // human-readable path
	pathKinds: [...string] // kinds traversed in order, drives invariants
	terminal:              #Endpoint

	requiresWs:        list.Contains(wsOnlyMethods, T.request.method)
	hasFailoverOnPath: list.Contains(T.pathKinds, "Failover")
	hasCachedOnPath:   list.Contains(T.pathKinds, "Cached")

	// I1 — WS-only methods terminate at a #WsRemote.
	if T.requiresWs {
		terminal: kind: "WsRemote"
	}

	// I2 — a WS-only path cannot pass through Cached.
	if T.requiresWs {
		hasCachedOnPath: false
	}

	// I3 — a Failover on a WS-only path resolves to #WsRemote on the branch this
	// trace exercises (both branches covered by separate traces).
	if T.requiresWs && T.hasFailoverOnPath {
		terminal: kind: "WsRemote"
	}
}

#Traces: [Name=_]: #Trace & {name: Name}
