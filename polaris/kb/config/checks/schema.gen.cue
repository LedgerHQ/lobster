// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @generated: L1 config struct, union, and enum facts extracted from compiled Scala descriptors.
// @ref: @/polaris/generator/ConfigSchemaExportSpec.scala
// @ref: $> mise run docs:gen
package checks

configSchemaCatalog: {
	structs: {
		"#AlwaysDisabled": {
			cueDef:        "#AlwaysDisabled"
			scalaClass:    "HealthCheckDesc.AlwaysDisabled"
			discriminator: "AlwaysDisabled"
			fields:        []
		}
		"#AlwaysEnabled": {
			cueDef:        "#AlwaysEnabled"
			scalaClass:    "HealthCheckDesc.AlwaysEnabled"
			discriminator: "AlwaysEnabled"
			fields:        []
		}
		"#Backpressure": {
			cueDef:        "#Backpressure"
			scalaClass:    "RemoteDesc.Backpressure"
			discriminator: "Backpressure"
			fields: [
				{name: "remote", scalaType: "RemoteDesc", required: true},
				{name: "strategy", scalaType: "BackpressureStrategyDesc", required: true},
				{name: "name", scalaType: "String", required: true},
			]
		}
		"#Cache": {
			cueDef:        "#Cache"
			scalaClass:    "RemoteDesc.Cache"
			discriminator: "Cache"
			fields: [
				{name: "remote", scalaType: "RemoteDesc", required: true},
				{name: "ttl", scalaType: "FiniteDuration", required: true},
				{name: "name", scalaType: "String", required: true},
				{name: "store", scalaType: "String", required: true},
			]
		}
		"#CheckHttp": {
			cueDef:        "#CheckHttp"
			scalaClass:    "HealthCheckActionDesc.CheckHttp"
			discriminator: "CheckHttp"
			fields: [
				{name: "path", scalaType: "String", required: true},
			]
		}
		"#CheckJrpc": {
			cueDef:        "#CheckJrpc"
			scalaClass:    "HealthCheckActionDesc.CheckJrpc"
			discriminator: "CheckJrpc"
			fields: [
				{name: "request", scalaType: "WireRequest", required: true},
			]
		}
		"#CheckJrpcWs": {
			cueDef:        "#CheckJrpcWs"
			scalaClass:    "HealthCheckActionDesc.CheckJrpcWs"
			discriminator: "CheckJrpcWs"
			fields:        []
		}
		"#Deny": {
			cueDef:        "#Deny"
			scalaClass:    "RemoteDesc.Deny"
			discriminator: "Deny"
			fields: [
				{name: "name", scalaType: "String", required: true},
			]
		}
		"#FallBack": {
			cueDef:        "#FallBack"
			scalaClass:    "RemoteDesc.FallBack"
			discriminator: "FallBack"
			fields: [
				{name: "name", scalaType: "String", required: true},
				{name: "primary", scalaType: "RemoteDesc", required: true},
				{name: "fallback", scalaType: "RemoteDesc", required: true},
			]
		}
		"#Frontend": {
			cueDef:     "#Frontend"
			scalaClass: "FrontendDesc"
			fields: [
				{name: "httpPath", scalaType: "Option<Uri$Path>", required: false},
				{name: "remote", scalaType: "RemoteDesc", required: true},
				{name: "logRpcError", scalaType: "Option<FrontendRpcErrorLogDesc>", required: false},
				{name: "wsPath", scalaType: "Option<Uri$Path>", required: false},
			]
		}
		"#HttpEndpoint": {
			cueDef:        "#HttpEndpoint"
			scalaClass:    "RemoteDesc.HttpEndpoint"
			discriminator: "HttpEndpoint"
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
		}
		"#Instrumented": {
			cueDef:        "#Instrumented"
			scalaClass:    "RemoteDesc.Instrumented"
			discriminator: "Instrumented"
			fields: [
				{name: "remote", scalaType: "RemoteDesc", required: true},
				{name: "name", scalaType: "String", required: true},
			]
		}
		"#JrpcFailover": {
			cueDef:        "#JrpcFailover"
			scalaClass:    "RemoteDesc.Failover"
			discriminator: "JrpcFailover"
			fields: [
				{name: "name", scalaType: "String", required: true},
				{name: "primary", scalaType: "RemoteDesc", required: true},
				{name: "fallback", scalaType: "RemoteDesc", required: true},
				{name: "mode", scalaType: "FailoverHealthMode", required: false},
				{name: "nonFailoverErrorCodes", scalaType: "List<Int>", required: false},
				{name: "failoverOnEmptyResult", scalaType: "Boolean", required: false},
			]
		}
		"#LoadBalancer": {
			cueDef:        "#LoadBalancer"
			scalaClass:    "RemoteDesc.LoadBalancer"
			discriminator: "LoadBalancer"
			fields: [
				{name: "remotes", scalaType: "List<WeightedRemote | RemoteDesc>", required: true},
				{name: "name", scalaType: "String", required: true},
				{name: "strategy", scalaType: "LoadBalancerStrategyDesc", required: true},
			]
		}
		"#LobsterConfig": {
			cueDef:     "#LobsterConfig"
			scalaClass: "LobsterDesc"
			fields: [
				{name: "remote", scalaType: "TopologyDesc", required: true},
				{name: "host", scalaType: "Host", required: false},
				{name: "port", scalaType: "Port", required: false},
				{name: "adminHost", scalaType: "Host", required: false},
				{name: "adminPort", scalaType: "Port", required: false},
				{name: "log", scalaType: "scribe.Level", required: false},
				{name: "telemetry", scalaType: "Telemetry$Enabled", required: false},
				{name: "telemetryServiceName", scalaType: "Option<String>", required: false},
				{name: "parsing", scalaType: "ParserMode", required: false},
				{name: "maxIncomingBatchSize", scalaType: "Int", required: false},
				{name: "maxResponseBufferBytes", scalaType: "Long", required: false},
				{name: "userAgents", scalaType: "List<UserAgentDesc>", required: false},
				{name: "sampler", scalaType: "Option<SamplerDesc>", required: false},
				{name: "exposeUpstreamHeader", scalaType: "Boolean", required: false},
			]
		}
		"#Memory": {
			cueDef:        "#Memory"
			scalaClass:    "StoreStrategyDesc.Memory"
			discriminator: "Memory"
			fields: [
				{name: "maxBytes", scalaType: "Long", required: true},
			]
		}
		"#MethodFilter": {
			cueDef:        "#MethodFilter"
			scalaClass:    "RemoteDesc.MethodFilter"
			discriminator: "MethodFilter"
			fields: [
				{name: "name", scalaType: "String", required: true},
				{name: "remote", scalaType: "RemoteDesc", required: true},
				{name: "mode", scalaType: "MethodFilterMode", required: true},
				{name: "methods", scalaType: "List<String>", required: true},
			]
		}
		"#Mirror": {
			cueDef:        "#Mirror"
			scalaClass:    "RemoteDesc.Mirror"
			discriminator: "Mirror"
			fields: [
				{name: "name", scalaType: "String", required: true},
				{name: "primary", scalaType: "RemoteDesc", required: true},
				{name: "shadow", scalaType: "RemoteDesc", required: true},
				{name: "maxConcurrent", scalaType: "Int", required: false},
				{name: "timeout", scalaType: "FiniteDuration", required: false},
			]
		}
		"#OutlierDetection": {
			cueDef:        "#OutlierDetection"
			scalaClass:    "RemoteDesc.OutlierDetection"
			discriminator: "OutlierDetection"
			fields: [
				{name: "name", scalaType: "String", required: true},
				{name: "remote", scalaType: "RemoteDesc", required: true},
				{name: "consecutiveFailures", scalaType: "Int", required: false},
				{name: "baseEjectionTime", scalaType: "FiniteDuration", required: false},
				{name: "maxEjectionTime", scalaType: "FiniteDuration", required: false},
				{name: "nonErrorHttpStatusCodes", scalaType: "List<Int>", required: false},
				{name: "jrpcErrorCodes", scalaType: "List<Int>", required: false},
			]
		}
		"#ParamBranch": {
			cueDef:     "#ParamBranch"
			scalaClass: "ParamBranch"
			fields: [
				{name: "value", scalaType: "String", required: true},
				{name: "remote", scalaType: "RemoteDesc", required: true},
			]
		}
		"#ParamSwitch": {
			cueDef:        "#ParamSwitch"
			scalaClass:    "RemoteDesc.ParamSwitch"
			discriminator: "ParamSwitch"
			fields: [
				{name: "name", scalaType: "String", required: true},
				{name: "path", scalaType: "String", required: true},
				{name: "remotes", scalaType: "List<ParamBranch>", required: true},
				{name: "default", scalaType: "RemoteDesc", required: true},
				{name: "healthMode", scalaType: "SwitchHealthMode", required: false},
			]
		}
		"#PeakEwma": {
			cueDef:        "#PeakEwma"
			scalaClass:    "LoadBalancerStrategyDesc.PeakEwma"
			discriminator: "PeakEwma"
			fields: [
				{name: "decay", scalaType: "FiniteDuration", required: false},
				{name: "nonErrorHttpStatusCodes", scalaType: "List<Int>", required: false},
				{name: "jrpcErrorCodes", scalaType: "List<Int>", required: false},
			]
		}
		"#Periodic": {
			cueDef:        "#Periodic"
			scalaClass:    "HealthCheckDesc.Periodic"
			discriminator: "Periodic"
			fields: [
				{name: "action", scalaType: "HealthCheckActionDesc", required: true},
				{name: "period", scalaType: "FiniteDuration", required: true},
			]
		}
		"#Postgresql": {
			cueDef:        "#Postgresql"
			scalaClass:    "StoreStrategyDesc.Postgresql"
			discriminator: "Postgresql"
			fields: [
				{name: "connectionUri", scalaType: "postgresql.PostgresUri", required: true},
				{name: "network", scalaType: "String", required: true},
				{name: "table", scalaType: "String", required: true},
				{name: "maxConns", scalaType: "Int", required: true},
				{name: "readTimeout", scalaType: "FiniteDuration", required: true},
				{name: "writeTimeout", scalaType: "FiniteDuration", required: true},
			]
		}
		"#QueryParamBranch": {
			cueDef:     "#QueryParamBranch"
			scalaClass: "QueryParamBranch"
			fields: [
				{name: "value", scalaType: "String", required: true},
				{name: "remote", scalaType: "RemoteDesc", required: true},
			]
		}
		"#QueryParamSwitch": {
			cueDef:        "#QueryParamSwitch"
			scalaClass:    "RemoteDesc.QueryParamSwitch"
			discriminator: "QueryParamSwitch"
			fields: [
				{name: "name", scalaType: "String", required: true},
				{name: "key", scalaType: "String", required: true},
				{name: "remotes", scalaType: "List<QueryParamBranch>", required: true},
				{name: "default", scalaType: "RemoteDesc", required: true},
				{name: "healthMode", scalaType: "SwitchHealthMode", required: false},
			]
		}
		"#RefreshConfig": {
			cueDef:     "#RefreshConfig"
			scalaClass: "RefreshConfig"
			fields: [
				{name: "interval", scalaType: "FiniteDuration", required: true},
				{name: "time", scalaType: "Option<LocalTime>", required: false},
				{name: "zone", scalaType: "ZoneId", required: false},
			]
		}
		"#Rewrite": {
			cueDef:        "#Rewrite"
			scalaClass:    "RemoteDesc.Rewrite"
			discriminator: "Rewrite"
			fields: [
				{name: "name", scalaType: "String", required: true},
				{name: "remote", scalaType: "RemoteDesc", required: true},
				{name: "mapping", scalaType: "Map<String, String>", required: true},
			]
		}
		"#RpcErrorLog": {
			cueDef:     "#RpcErrorLog"
			scalaClass: "FrontendRpcErrorLogDesc"
			fields: [
				{name: "method", scalaType: "String", required: true},
			]
		}
		"#SamplerConfig": {
			cueDef:     "#SamplerConfig"
			scalaClass: "SamplerDesc"
			fields: [
				{name: "salt", scalaType: "String", required: true},
				{name: "maxDuration", scalaType: "FiniteDuration", required: false},
			]
		}
		"#Store": {
			cueDef:     "#Store"
			scalaClass: "StoreDesc"
			fields: [
				{name: "strategy", scalaType: "StoreStrategyDesc", required: true},
				{name: "backpressure", scalaType: "Option<StoreBackpressureDesc>", required: false},
			]
		}
		"#StoreBackpressure": {
			cueDef:     "#StoreBackpressure"
			scalaClass: "StoreBackpressureDesc"
			fields: [
				{name: "maxConcurrent", scalaType: "Int", required: true},
			]
		}
		"#Switch": {
			cueDef:        "#Switch"
			scalaClass:    "RemoteDesc.Switch"
			discriminator: "Switch"
			fields: [
				{name: "name", scalaType: "String", required: true},
				{name: "remotes", scalaType: "List<SwitchBranch>", required: true},
				{name: "default", scalaType: "RemoteDesc", required: true},
				{name: "healthMode", scalaType: "SwitchHealthMode", required: false},
				{name: "routing", scalaType: "RoutingMode", required: false},
			]
		}
		"#SwitchBranch": {
			cueDef:     "#SwitchBranch"
			scalaClass: "SwitchBranch"
			fields: [
				{name: "name", scalaType: "String", required: true},
				{name: "remote", scalaType: "RemoteDesc", required: true},
			]
		}
		"#TokenBucket": {
			cueDef:        "#TokenBucket"
			scalaClass:    "BackpressureStrategyDesc.TokenBucket"
			discriminator: "TokenBucket"
			fields: [
				{name: "capacity", scalaType: "Long", required: true},
				{name: "refresh", scalaType: "RefreshConfig", required: true},
			]
		}
		"#Topology": {
			cueDef:     "#Topology"
			scalaClass: "TopologyDesc"
			fields: [
				{name: "backends", scalaType: "Map<String, RemoteDesc>", required: true},
				{name: "frontends", scalaType: "Map<String, FrontendDesc>", required: true},
				{name: "stores", scalaType: "Map<String, StoreDesc>", required: false},
			]
		}
		"#UserAgent": {
			cueDef:     "#UserAgent"
			scalaClass: "UserAgentDesc"
			fields: [
				{name: "name", scalaType: "String", required: true},
				{name: "pattern", scalaType: "String", required: true},
			]
		}
		"#WeightedRemote": {
			cueDef:     "#WeightedRemote"
			scalaClass: "WeightedRemote"
			fields: [
				{name: "remote", scalaType: "RemoteDesc", required: true},
				{name: "weight", scalaType: "Int", required: true},
			]
		}
		"#WeightedRoundRobin": {
			cueDef:        "#WeightedRoundRobin"
			scalaClass:    "LoadBalancerStrategyDesc.WeightedRoundRobin"
			discriminator: "WeightedRoundRobin"
			fields:        []
		}
		"#WireRequest": {
			cueDef:     "#WireRequest"
			scalaClass: "WireRequest"
			fields: [
				{name: "id", scalaType: "RequestID", required: true},
				{name: "method", scalaType: "String", required: true},
				{name: "params", scalaType: "Option<io.circe.Json>", required: false},
				{name: "jsonrpc", scalaType: "Option<String>", required: false},
			]
		}
		"#WsEndpoint": {
			cueDef:        "#WsEndpoint"
			scalaClass:    "RemoteDesc.WsEndpoint"
			discriminator: "WsEndpoint"
			fields: [
				{name: "name", scalaType: "String", required: true},
				{name: "uri", scalaType: "String", required: true},
				{name: "authToken", scalaType: "String", required: false},
				{name: "healthDesc", scalaType: "HealthCheckDesc", required: false},
				{name: "ignoreInvalidCert", scalaType: "Boolean", required: false},
				{name: "timeout", scalaType: "Option<FiniteDuration>", required: false},
			]
		}
	}
	enums: {
		"#FailoverHealthMode": ["All", "Any"]
		"#MethodFilterMode":   ["Allow", "Deny"]
		"#ParserMode":         ["Lenient", "Strict"]
		"#RoutingMode":        ["Exact", "Regexp"]
		"#SwitchHealthMode":   ["AnyHealthy", "AllHealthy", "AlwaysEnabled"]
		"#Telemetry":          ["Yes", "No", "LoadTest"]
		"#Version":            ["V1", "V2"]
	}
	unions: {
		BackpressureStrategy: ["TokenBucket"]
		HealthCheck:          ["AlwaysDisabled", "AlwaysEnabled", "Periodic"]
		HealthCheckAction:    ["CheckHttp", "CheckJrpc", "CheckJrpcWs"]
		LoadBalancerStrategy: ["PeakEwma", "WeightedRoundRobin"]
		Remote:               ["Backpressure", "Cache", "Deny", "FallBack", "HttpEndpoint", "Instrumented", "JrpcFailover", "LoadBalancer", "MethodFilter", "Mirror", "OutlierDetection", "ParamSwitch", "QueryParamSwitch", "Rewrite", "Switch", "WsEndpoint"]
		StoreStrategy:        ["Memory", "Postgresql"]
	}
}
