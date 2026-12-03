// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @generated: L1 remote facts extracted from compiled RemoteDesc types and live tests.
// @ref: @/src/test/scala/lobster/polaris/LobsterKbExportSpec.scala
// @ref: $> mise run gen:lobster-kb
package lobster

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
		source:         "src/main/scala/lobster/remotes/Backpressure.scala"
		testSource:     "src/test/scala/lobster/remotes/BackpressureTest.scala"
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
		]
		source:         "src/main/scala/lobster/remotes/Cached.scala"
		testSource:     "src/test/scala/lobster/remotes/CachedTest.scala"
		exampleConfigs: ["config/cached.cue"]
	}
	Coalesce: {
		tomlType:        "Coalesce"
		slug:            "coalesce"
		scalaClass:      "RemoteDesc.Coalesce"
		category:        "performance"
		healthSemantics: "DelegatesToChild"
		supportsWs:      false
		supportsBatch:   true
		fields: [
			{name: "remote", scalaType: "RemoteDesc", required: true},
			{name: "name", scalaType: "String", required: true},
		]
		source:         "src/main/scala/lobster/remotes/Coalesce.scala"
		testSource:     "src/test/scala/lobster/remotes/CoalesceTest.scala"
		exampleConfigs: []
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
		source:          "src/main/scala/lobster/remotes/Deny.scala"
		testSource:      "src/test/scala/lobster/remotes/DenyTest.scala"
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
		source:         "src/main/scala/lobster/remotes/Fallback.scala"
		testSource:     "src/test/scala/lobster/remotes/FallbackTest.scala"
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
		]
		source:         "src/main/scala/lobster/remotes/HttpRemote.scala"
		testSource:     "src/test/scala/lobster/remotes/Http4sRemoteTest.scala"
		exampleConfigs: ["config/backpressure.cue", "config/bitcoin-nodes.cue", "config/cached.cue", "config/health-checks.cue", "config/load-balancer.cue", "config/method-filter.cue", "config/method-routing.cue", "config/mev-protection.cue", "config/mev-query-param.cue", "config/multiple-endpoints.cue", "config/query-param-routing.cue", "config/regexp-routing.cue", "config/rpc-error-logging.cue", "config/simple.cue", "config/solana-routing.cue", "config/template.cue", "config/websocket-allowlist.cue", "config/websocket.cue"]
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
		source:         "src/main/scala/lobster/remotes/Instrumented.scala"
		testSource:     "src/test/scala/lobster/remotes/PerMethodMetricsTest.scala"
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
		]
		source:         "src/main/scala/lobster/remotes/Failover.scala"
		testSource:     "src/test/scala/lobster/remotes/FailoverTest.scala"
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
			{name: "remotes", scalaType: "List<WeightedRemote>", required: true},
		]
		source:         "src/main/scala/lobster/remotes/LoadBalancer.scala"
		testSource:     "src/test/scala/lobster/remotes/LoadBalancerTest.scala"
		exampleConfigs: ["config/bitcoin-nodes.cue", "config/load-balancer.cue", "config/mev-protection.cue", "config/multiple-endpoints.cue"]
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
		source:         "src/main/scala/lobster/remotes/MethodFilter.scala"
		testSource:     "src/test/scala/lobster/remotes/MethodFilterTest.scala"
		exampleConfigs: ["config/method-filter.cue"]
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
		source:         "src/main/scala/lobster/remotes/Switch.scala"
		testSource:     "src/test/scala/lobster/remotes/SwitchOnQueryParamTest.scala"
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
		source:         "src/main/scala/lobster/SimpleInterpreter.scala"
		testSource:     "src/test/scala/lobster/config/LobsterDescMultiParsingTest.scala"
		exampleConfigs: ["config/backpressure.cue", "config/bitcoin-nodes.cue", "config/cached.cue", "config/health-checks.cue", "config/load-balancer.cue", "config/method-filter.cue", "config/method-routing.cue", "config/mev-protection.cue", "config/mev-query-param.cue", "config/multiple-endpoints.cue", "config/query-param-routing.cue", "config/regexp-routing.cue", "config/rpc-error-logging.cue", "config/simple.cue", "config/solana-routing.cue", "config/template.cue", "config/websocket-allowlist.cue", "config/websocket.cue"]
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
		source:         "src/main/scala/lobster/remotes/Rewrite.scala"
		testSource:     "src/test/scala/lobster/config/LobsterDescMultiParsingTest.scala"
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
		source:         "src/main/scala/lobster/remotes/Switch.scala"
		testSource:     "src/test/scala/lobster/remotes/SwitchOnJrpcMethodTest.scala"
		exampleConfigs: ["config/method-routing.cue", "config/mev-protection.cue", "config/regexp-routing.cue", "config/solana-routing.cue", "config/websocket-allowlist.cue", "config/websocket.cue"]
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
		source:         "src/main/scala/lobster/remotes/WsRemote.scala"
		testSource:     "src/test/scala/lobster/proxy/WsIntegrationTest.scala"
		exampleConfigs: ["config/method-filter.cue", "config/websocket-allowlist.cue", "config/websocket.cue"]
	}
}
