@experiment(try)

// Lobster topology — algebraic data type for the Remote tree.
//
// This file mirrors the Scala `Remote` / `RemoteDesc` ADT. Trace-support types
// that exist only to run the example invariants (and have no Scala counterpart)
// live in topology-example.cue.

package lobster

// ─── WS-only method surface ──────────────────────────────────────────

// Methods that need a long-lived connection and so cannot be served over HTTP.
// #Trace enforces that these routes terminate at a #WsRemote. Porting to another
// chain = edit this list.
wsOnlyMethods: ["eth_subscribe", "eth_unsubscribe"]

// ─── Remote algebra ─────────────────────────────────────────────────────────────

// #HttpRemote — http(s) endpoint, finite response stream (Phase 1, unchanged).
#HttpRemote: {
	kind: "HttpRemote"
	name: string
	uri:  string // http:// or https://
}

// #WsRemote — ws(s) endpoint, one multiplexed connection, possibly-infinite stream.
#WsRemote: {
	kind: "WsRemote"
	name: string
	uri:  string // ws:// or wss://
}

#WeightedRemote: {
	weight: uint & >0 | *1
	remote: #Remote
}

#LoadBalancer: {
	kind: "LoadBalancer"
	branches: [...#WeightedRemote]
}

// Failover — collect ResponseFrame.Error frames from the primary (keyed by id),
// replay them on the secondary. Also the subscription failover path: #WsRemote
// turns a dead connection into one Error per pending id, so #Failover handles WS
// exactly like HTTP — no dedicated WS combinator.
#Failover: {
	kind:      "Failover"
	primary:   #Remote
	secondary: #Remote
}

#Fallback: {
	kind:      "Fallback"
	primary:   #Remote
	secondary: #Remote
}

#SwitchBranch: {
	method: string
	remote: #Remote
}

#Switch: {
	kind: "Switch"
	branches: [...#SwitchBranch]
	default: #Remote
	routing: "exact" | "regexp" | *"exact"
}

#QueryParamBranch: {
	value:  string
	remote: #Remote
}

#QueryParamSwitch: {
	kind: "QueryParamSwitch"
	key:  string
	branches: [...#QueryParamBranch]
	default: #Remote
}

#Rewrite: {
	kind:  "Rewrite"
	inner: #Remote
	mapping: {[string]: string}
}

#Instrumented: {
	kind:  "Instrumented"
	inner: #Remote
	name:  string
}

#Cached: {
	kind:       "Cached"
	inner:      #Remote
	ttlSeconds: uint & >0
}

// ─── The closed disjunction ─────────────────────────────────────────────────────

#Remote:
	#HttpRemote |
	#WsRemote |
	#LoadBalancer |
	#Failover |
	#Fallback |
	#Switch |
	#QueryParamSwitch |
	#Rewrite |
	#Instrumented |
	#Cached
