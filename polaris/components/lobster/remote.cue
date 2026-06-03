// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

// Where a request can go: either a single node, or a building block that
// chooses, retries, or rewrites before passing it on. These nest to form a tree.

// A backend referenced by its `remote.backends` name (bare string in TOML).
#Ref: string

#Endpoint: {
	type:               "Endpoint"
	name:               string
	uri:                string
	path?:              string
	authToken?:         string
	healthDesc?:        #HealthCheck
	version?:           #Version
	ignoreInvalidCert?: bool
	timeout?:           #Duration
}

#WeightedRemote: {
	remote: #Remote
	weight: int & >0
}

#LoadBalancer: {
	type: "LoadBalancer"
	remotes: [...#WeightedRemote]
}

#FallBack: {
	type:     "FallBack"
	primary:  #Remote
	fallback: #Remote
}

// Replays JSON-RPC error frames from primary on fallback.
#JrpcFailover: {
	type:     "JrpcFailover"
	primary:  #Remote
	fallback: #Remote
}

#SwitchBranch: {
	name:   #RpcMethod
	remote: #Remote
}

// Route by method. Under Regexp, branch order matters (specific first).
#Switch: {
	type: "Switch"
	remotes: [...#SwitchBranch]
	default:     #Remote
	routing?:    #RoutingMode
	healthMode?: #SwitchHealthMode
}

#QueryParamBranch: {
	value:  string
	remote: #Remote
}

#QueryParamSwitch: {
	type: "QueryParamSwitch"
	key:  string
	remotes: [...#QueryParamBranch]
	default:     #Remote
	healthMode?: #SwitchHealthMode
}

#Rewrite: {
	type:   "Rewrite"
	remote: #Remote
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
}

#Remote:
	#Ref |
	#Endpoint |
	#LoadBalancer |
	#FallBack |
	#JrpcFailover |
	#Switch |
	#QueryParamSwitch |
	#Rewrite |
	#Instrumented |
	#Cache
