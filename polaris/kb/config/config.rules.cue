// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Cogen invariants verifying CUE config schemas against Scala config descriptors and enums.
// @ref: @/polaris/kb/config/schema.gen.cue
// @ref: @/polaris/generator/ConfigSchemaExportSpec.scala
package config

import "list"

_expectedConfigStructs: [
	"#LobsterConfig",
	"#Topology",
	"#Frontend",
	"#RpcErrorLog",
	"#CacheBudget",
	"#UserAgent",
	"#WeightedRemote",
	"#SwitchBranch",
	"#QueryParamBranch",
	"#HttpEndpoint",
	"#WsEndpoint",
	"#LoadBalancer",
	"#FallBack",
	"#JrpcFailover",
	"#Switch",
	"#QueryParamSwitch",
	"#Rewrite",
	"#Instrumented",
	"#Cache",
	"#Coalesce",
	"#Backpressure",
	"#Deny",
	"#MethodFilter",
	"#RefreshConfig",
	"#TokenBucket",
]

_enumConstraints: {
	"#Telemetry":          #Telemetry
	"#ParserMode":         #ParserMode
	"#Version":            #Version
	"#RoutingMode":        #RoutingMode
	"#SwitchHealthMode":   #SwitchHealthMode
	"#FailoverHealthMode": #FailoverHealthMode
	"#MethodFilterMode":   #MethodFilterMode
}

configChecks: {
	[string]: true

	// @invariant: C1, every expected CUE config definition is extracted from a compiled Scala descriptor.
	for def in _expectedConfigStructs {
		"C1 \(def): config schema extracted from Scala": configSchemaCatalog.structs[def].cueDef == def
	}

	// @invariant: C2, every Scala enum value unifies with its corresponding CUE enum type.
	for enumDef, values in configSchemaCatalog.enums
	for v in values {
		"C2 \(enumDef).\(v): Scala enum value accepted by CUE schema": (v & _enumConstraints[enumDef]) == v
	}

	// @invariant: C3, #LobsterConfig requires only `remote`; all other root keys have Scala defaults.
	let RootRequired = [for f in configSchemaCatalog.structs["#LobsterConfig"].fields if f.required {f.name}]
	"C3: #LobsterConfig requires only remote": len(RootRequired) == 1 && list.Contains(RootRequired, "remote")
}
