// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @generated: L1 remote facts extracted from compiled RemoteDesc types and live tests.
// @ref: @/polaris/generator/LobsterKbExportSpec.scala
// @ref: $> mise run docs:gen
package remotes

remotesCatalog: remotes: {
	Backpressure: {
		tomlType:        "Backpressure"
		slug:            "backpressure"
		scalaClass:      "RemoteDesc.Backpressure"
		category:        "resilience"
		healthSemantics: "DelegatesToChild"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "remote", scalaType: "RemoteDesc", required: true},
			{name: "strategy", scalaType: "BackpressureStrategyDesc", required: true},
			{name: "name", scalaType: "String", required: true},
		]
		exampleConfigs: ["config/backpressure.cue"]
	}
	Cache: {
		tomlType:        "Cache"
		slug:            "cache"
		scalaClass:      "RemoteDesc.Cache"
		category:        "performance"
		healthSemantics: "DelegatesToChild"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "remote", scalaType: "RemoteDesc", required: true},
			{name: "ttl", scalaType: "FiniteDuration", required: true},
			{name: "name", scalaType: "String", required: true},
			{name: "store", scalaType: "RemoteDesc", required: true},
		]
		exampleConfigs: ["config/cached.cue", "config/shared-cache.cue"]
	}
	Deny: {
		tomlType:        "Deny"
		slug:            "deny"
		scalaClass:      "RemoteDesc.Deny"
		category:        "policy"
		healthSemantics: "AlwaysEnabled"
		supportsWs:      true
		supportsBatch:   true
		fields:          []
		exampleConfigs:  ["config/websocket-allowlist.cue"]
	}
	FallBack: {
		tomlType:        "FallBack"
		slug:            "fallback"
		scalaClass:      "RemoteDesc.FallBack"
		category:        "resilience"
		healthSemantics: "AnyOfChildren"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "primary", scalaType: "RemoteDesc", required: true},
			{name: "fallback", scalaType: "RemoteDesc", required: true},
		]
		exampleConfigs: ["config/health-checks.cue", "config/mev-protection.cue"]
	}
	HttpEndpoint: {
		tomlType:        "HttpEndpoint"
		slug:            "http-endpoint"
		scalaClass:      "RemoteDesc.HttpEndpoint"
		category:        "leaf"
		healthSemantics: "Configurable"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "name", scalaType: "String", required: true},
			{name: "uri", scalaType: "String", required: true},
			{name: "path", scalaType: "String", required: false},
			{name: "authToken", scalaType: "String", required: false},
			{name: "healthDesc", scalaType: "HealthCheckDesc", required: false},
			{name: "version", scalaType: "Version", required: false},
			{name: "ignoreInvalidCert", scalaType: "Boolean", required: false},
			{name: "timeout", scalaType: "Option<FiniteDuration>", required: false},
			{name: "retries", scalaType: "Int", required: false},
		]
		exampleConfigs: ["config/backpressure.cue", "config/bitcoin-nodes.cue", "config/cached.cue", "config/health-checks.cue", "config/load-balancer.cue", "config/method-filter.cue", "config/method-routing.cue", "config/mev-protection.cue", "config/mev-query-param.cue", "config/multiple-endpoints.cue", "config/query-param-routing.cue", "config/regexp-routing.cue", "config/rpc-error-logging.cue", "config/shared-cache.cue", "config/simple.cue", "config/solana-routing.cue", "config/template.cue", "config/websocket-allowlist.cue", "config/websocket.cue"]
	}
	Instrumented: {
		tomlType:        "Instrumented"
		slug:            "instrumented"
		scalaClass:      "RemoteDesc.Instrumented"
		category:        "observability"
		healthSemantics: "DelegatesToChild"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "remote", scalaType: "RemoteDesc", required: true},
			{name: "name", scalaType: "String", required: true},
		]
		exampleConfigs: []
	}
	JrpcFailover: {
		tomlType:        "JrpcFailover"
		slug:            "jrpc-failover"
		scalaClass:      "RemoteDesc.Failover"
		category:        "resilience"
		healthSemantics: "Configurable"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "primary", scalaType: "RemoteDesc", required: true},
			{name: "fallback", scalaType: "RemoteDesc", required: true},
			{name: "mode", scalaType: "FailoverHealthMode", required: false},
			{name: "nonFailoverErrorCodes", scalaType: "List<Int>", required: false},
			{name: "failoverOnEmptyResult", scalaType: "Boolean", required: false},
		]
		exampleConfigs: []
	}
	LoadBalancer: {
		tomlType:        "LoadBalancer"
		slug:            "load-balancer"
		scalaClass:      "RemoteDesc.LoadBalancer"
		category:        "routing"
		healthSemantics: "AnyOfChildren"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "strategy", scalaType: "LoadBalancerStrategyDesc", required: true},
		]
		exampleConfigs: ["config/bitcoin-nodes.cue", "config/load-balancer.cue", "config/mev-protection.cue", "config/multiple-endpoints.cue"]
	}
	Memory: {
		tomlType:        "Memory"
		slug:            "memory"
		scalaClass:      "RemoteDesc.Memory"
		category:        "leaf"
		healthSemantics: "AlwaysEnabled"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "maxBytes", scalaType: "Long", required: true},
		]
		exampleConfigs: ["config/cached.cue", "config/shared-cache.cue"]
	}
	MethodFilter: {
		tomlType:        "MethodFilter"
		slug:            "method-filter"
		scalaClass:      "RemoteDesc.MethodFilter"
		category:        "policy"
		healthSemantics: "DelegatesToChild"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "remote", scalaType: "RemoteDesc", required: true},
			{name: "mode", scalaType: "MethodFilterMode", required: true},
			{name: "methods", scalaType: "List<String>", required: true},
		]
		exampleConfigs: ["config/method-filter.cue"]
	}
	OutlierDetection: {
		tomlType:        "OutlierDetection"
		slug:            "outlier-detection"
		scalaClass:      "RemoteDesc.OutlierDetection"
		category:        "resilience"
		healthSemantics: "DelegatesToChild"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "remote", scalaType: "RemoteDesc", required: true},
			{name: "consecutiveFailures", scalaType: "Int", required: false},
			{name: "baseEjectionTime", scalaType: "FiniteDuration", required: false},
			{name: "maxEjectionTime", scalaType: "FiniteDuration", required: false},
			{name: "nonErrorHttpStatusCodes", scalaType: "List<Int>", required: false},
			{name: "jrpcErrorCodes", scalaType: "List<Int>", required: false},
		]
		exampleConfigs: ["config/shared-cache.cue"]
	}
	Postgresql: {
		tomlType:        "Postgresql"
		slug:            "postgresql"
		scalaClass:      "RemoteDesc.Postgresql"
		category:        "leaf"
		healthSemantics: "BuiltIn"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "name", scalaType: "String", required: true},
			{name: "connectionUri", scalaType: "PostgresUri", required: true},
			{name: "network", scalaType: "String", required: true},
			{name: "table", scalaType: "String", required: true},
			{name: "maxConns", scalaType: "Int", required: true},
			{name: "maxBytes", scalaType: "Long", required: true},
			{name: "getTimeout", scalaType: "FiniteDuration", required: true},
			{name: "setTimeout", scalaType: "FiniteDuration", required: true},
		]
		exampleConfigs: ["config/shared-cache.cue"]
	}
	QueryParamSwitch: {
		tomlType:        "QueryParamSwitch"
		slug:            "query-param-switch"
		scalaClass:      "RemoteDesc.QueryParamSwitch"
		category:        "routing"
		healthSemantics: "Configurable"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "key", scalaType: "String", required: true},
			{name: "remotes", scalaType: "List<QueryParamBranch>", required: true},
			{name: "default", scalaType: "RemoteDesc", required: true},
			{name: "healthMode", scalaType: "SwitchHealthMode", required: false},
		]
		exampleConfigs: ["config/mev-query-param.cue", "config/query-param-routing.cue"]
	}
	Ref: {
		tomlType:        "Ref"
		slug:            "ref"
		scalaClass:      "RemoteDesc.Ref"
		category:        "reference"
		healthSemantics: "ResolvedAtBuildTime"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "name", scalaType: "String", required: true},
		]
		exampleConfigs: ["config/backpressure.cue", "config/bitcoin-nodes.cue", "config/cached.cue", "config/health-checks.cue", "config/load-balancer.cue", "config/method-filter.cue", "config/method-routing.cue", "config/mev-protection.cue", "config/mev-query-param.cue", "config/multiple-endpoints.cue", "config/query-param-routing.cue", "config/regexp-routing.cue", "config/rpc-error-logging.cue", "config/shared-cache.cue", "config/simple.cue", "config/solana-routing.cue", "config/template.cue", "config/websocket-allowlist.cue", "config/websocket.cue"]
	}
	Rewrite: {
		tomlType:        "Rewrite"
		slug:            "rewrite"
		scalaClass:      "RemoteDesc.Rewrite"
		category:        "transform"
		healthSemantics: "DelegatesToChild"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "remote", scalaType: "RemoteDesc", required: true},
			{name: "mapping", scalaType: "Map<String, String>", required: true},
		]
		exampleConfigs: ["config/mev-protection.cue", "config/mev-query-param.cue"]
	}
	Switch: {
		tomlType:        "Switch"
		slug:            "switch"
		scalaClass:      "RemoteDesc.Switch"
		category:        "routing"
		healthSemantics: "Configurable"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "remotes", scalaType: "List<SwitchBranch>", required: true},
			{name: "default", scalaType: "RemoteDesc", required: true},
			{name: "healthMode", scalaType: "SwitchHealthMode", required: false},
			{name: "routing", scalaType: "RoutingMode", required: false},
		]
		exampleConfigs: ["config/method-routing.cue", "config/mev-protection.cue", "config/regexp-routing.cue", "config/shared-cache.cue", "config/solana-routing.cue", "config/websocket-allowlist.cue", "config/websocket.cue"]
	}
	WsEndpoint: {
		tomlType:        "WsEndpoint"
		slug:            "ws-endpoint"
		scalaClass:      "RemoteDesc.WsEndpoint"
		category:        "leaf"
		healthSemantics: "Configurable"
		supportsWs:      true
		supportsBatch:   true
		fields: [
			{name: "name", scalaType: "String", required: true},
			{name: "uri", scalaType: "String", required: true},
			{name: "authToken", scalaType: "String", required: false},
			{name: "healthDesc", scalaType: "HealthCheckDesc", required: false},
			{name: "ignoreInvalidCert", scalaType: "Boolean", required: false},
			{name: "timeout", scalaType: "Option<FiniteDuration>", required: false},
		]
		exampleConfigs: ["config/method-filter.cue", "config/websocket-allowlist.cue", "config/websocket.cue"]
	}
}
