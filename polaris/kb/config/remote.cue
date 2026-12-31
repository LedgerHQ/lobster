// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package config

// Where a request can go: either a single node, or a building block that
// chooses, retries, or rewrites before passing it on. These nest to form a tree.

// A backend referenced by its `remote.backends` name (bare string in TOML).
#Ref: string

#HttpEndpoint: {
	type:               "HttpEndpoint"
	name:               string
	uri:                #HttpUri
	path?:              string
	authToken?:         #AuthToken
	healthDesc?:        #HealthCheck
	version?:           #Version
	ignoreInvalidCert?: bool
	timeout?:           #Duration
	retries?:           int & >=0
}

#WsEndpoint: {
	type:               "WsEndpoint"
	name:               string
	uri:                #WsUri
	authToken?:         #AuthToken
	healthDesc?:        #HealthCheck
	ignoreInvalidCert?: bool
	timeout?:           #Duration
}

#WeightedRemote: {
	remote: #Remote
	weight: int & >0
}

#WeightedRoundRobin: {
	type: "WeightedRoundRobin"
}

#PeakEwma: {
	type:                     "PeakEwma"
	decay?:                   #Duration
	nonErrorHttpStatusCodes?: [...int]
	jrpcErrorCodes?:          [...int]
}

// Pluggable peer selection strategy (discriminated by `type`).
#LoadBalancerStrategy: #WeightedRoundRobin | #PeakEwma

#LoadBalancer: {
	type:     "LoadBalancer"
	name:     string
	strategy: #WeightedRoundRobin
	remotes:  [...#WeightedRemote]
} | {
	type:     "LoadBalancer"
	name:     string
	strategy: #PeakEwma
	remotes:  [...#Remote]
}

#FallBack: {
	type:     "FallBack"
	name:     string
	primary:  #Remote
	fallback: #Remote
}

#Mirror: {
	type:           "Mirror"
	name:           string
	primary:        #Remote
	shadow:         #Remote
	maxConcurrent?: int & >0
	timeout?:       #Duration
}

// Replays JSON-RPC error frames from primary on fallback.
#FailoverHealthMode: "All" | "Any"

#JrpcFailover: {
	type:     "JrpcFailover"
	name:     string
	primary:  #Remote
	fallback: #Remote
	mode?:    #FailoverHealthMode
	// JSON-RPC error codes returned as-is instead of replayed on fallback.
	nonFailoverErrorCodes?: [...int]
	// Whether `result: null` responses trigger failover to fallback (defaults to true).
	failoverOnEmptyResult?: bool
}

#SwitchBranch: {
	name:   #RpcMethod
	remote: #Remote
}

// Route by method. Under Regexp, branch order matters (specific first).
#Switch: {
	type:        "Switch"
	name:        string
	remotes:     [...#SwitchBranch]
	default:     #Remote
	routing?:    #RoutingMode
	healthMode?: #SwitchHealthMode
}

#QueryParamBranch: {
	value:  string
	remote: #Remote
}

#QueryParamSwitch: {
	type:        "QueryParamSwitch"
	name:        string
	key:         string
	remotes:     [...#QueryParamBranch]
	default:     #Remote
	healthMode?: #SwitchHealthMode
}

#ParamBranch: {
	value:  string
	remote: #Remote
}

// Route by a JSONPath expression inside the JSON-RPC `params` field (e.g. "$[1].commitment", "$[0]").
#ParamSwitch: {
	type:        "ParamSwitch"
	name:        string
	path:        string & =~"^\\$(\\[[0-9]+\\]|\\.[A-Za-z_][A-Za-z0-9_-]*)+$"
	remotes:     [...#ParamBranch]
	default:     #Remote
	healthMode?: #SwitchHealthMode
}

#Rewrite: {
	type:    "Rewrite"
	name:    string
	remote:  #Remote
	mapping: {[#RpcMethod]: #RpcMethod}
}

#Instrumented: {
	type:   "Instrumented"
	remote: #Remote
	name:   string
}

#Cache: {
	type:   "Cache"
	remote: #Remote
	ttl:    #Duration
	name:   string
	store:  string & !=""
}

// Keeps JSON-RPC responses in process memory.
#Memory: {
	type:     "Memory"
	maxBytes: int & >0
}

#Postgresql: {
	type:          "Postgresql"
	connectionUri: string & !=""
	network:       string & !=""
	table:         string & =~"^[A-Za-z_][A-Za-z0-9_]{0,62}$"
	maxConns:      int32 & >0
	readTimeout:   #Duration
	writeTimeout:  #Duration
}

#StoreStrategy: #Memory | #Postgresql

#StoreBackpressure: {
	maxConcurrent: int32 & >0
}

#Store: {
	strategy:      #StoreStrategy
	backpressure?: #StoreBackpressure
}

// Refill schedule for a token-bucket strategy. `interval` is the grid spacing (the Scala side
// rejects anything > 1 day). `time` (in `zone`, default UTC) is an optional wall-clock anchor for
// the grid's phase; only `time mod interval` is significant.
#RefreshConfig: {
	interval: #Duration
	time?:    string
	zone?:    string
}

#TokenBucket: {
	type:     "TokenBucket"
	capacity: int & >0
	refresh:  #RefreshConfig
}

// Pluggable admission strategy (discriminated by `type`).
#BackpressureStrategy: #TokenBucket

// Rate-limit a guarded remote; rejects with HTTP 429 when the strategy refuses.
#Backpressure: {
	type:     "Backpressure"
	remote:   #Remote
	strategy: #BackpressureStrategy
	name:     string
}

// Passive consecutive-failure outlier detection; ejects child via Check with progressive backoff.
#OutlierDetection: {
	type:                     "OutlierDetection"
	name:                     string
	remote:                   #Remote
	consecutiveFailures?:     int & >0
	baseEjectionTime?:        #Duration
	maxEjectionTime?:         #Duration
	nonErrorHttpStatusCodes?: [...int]
	jrpcErrorCodes?:          [...int]
}

// Answers every method with -32601 Method not found. As the `default` of a
// #Switch, it allows only the methods of the switch branches.
#Deny: {
	type: "Deny"
	name: string
}

// `Allow`: only the methods that match one of `methods` go to `remote`; `Deny`:
// those methods do not. A pattern is a regex that matches the whole method name.
// A method that does not go through gets -32601 Method not found.
#MethodFilter: {
	type:    "MethodFilter"
	name:    string
	mode:    #MethodFilterMode
	methods: [...string]
	remote:  #Remote
}

#Remote:
	#Ref |
		#HttpEndpoint |
		#WsEndpoint |
		#LoadBalancer |
		#FallBack |
		#Mirror |
		#JrpcFailover |
		#Switch |
		#QueryParamSwitch |
		#ParamSwitch |
		#Rewrite |
		#Instrumented |
		#Cache |
		#Backpressure |
		#OutlierDetection |
		#Deny |
		#MethodFilter
