// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Pure CUE cogen invariants verifying polaris/kb/config/*.cue against Scala config descriptors.
// @ref: @/polaris/kb/config/schema.gen.cue
// @ref: @/polaris/generator/ConfigSchemaExportSpec.scala
package config

import "list"

// Every CUE config struct definition under polaris/kb/config/.
_cueConfigDefs: {
	"#LobsterConfig":    #LobsterConfig
	"#Topology":         #Topology
	"#Frontend":         #Frontend
	"#RpcErrorLog":      #RpcErrorLog
	"#CacheBudget":      #CacheBudget
	"#UserAgent":        #UserAgent
	"#WeightedRemote":   #WeightedRemote
	"#SwitchBranch":     #SwitchBranch
	"#QueryParamBranch": #QueryParamBranch
	"#HttpEndpoint":     #HttpEndpoint
	"#WsEndpoint":       #WsEndpoint
	"#LoadBalancer":     #LoadBalancer
	"#FallBack":         #FallBack
	"#JrpcFailover":     #JrpcFailover
	"#Switch":           #Switch
	"#QueryParamSwitch": #QueryParamSwitch
	"#Rewrite":          #Rewrite
	"#Instrumented":     #Instrumented
	"#Cache":            #Cache
	"#Coalesce":         #Coalesce
	"#Backpressure":     #Backpressure
	"#Deny":             #Deny
	"#MethodFilter":     #MethodFilter
	"#RefreshConfig":    #RefreshConfig
	"#TokenBucket":      #TokenBucket
}

_enumConstraints: {
	"#Telemetry":          #Telemetry
	"#ParserMode":         #ParserMode
	"#Version":            #Version
	"#RoutingMode":        #RoutingMode
	"#SwitchHealthMode":   #SwitchHealthMode
	"#FailoverHealthMode": #FailoverHealthMode
	"#MethodFilterMode":   #MethodFilterMode
}

// Structural unification checks evaluated unconditionally by `cue vet ./polaris/kb/config -c`:
// 1. Scala -> CUE: every field on every Scala descriptor is allowed by its CUE #Def (catches missing/renamed fields in CUE).
// 2. CUE -> Scala: closing the struct with only Scala-required fields still unifies with #Def (catches extra required fields in CUE).
_schemaFieldChecks: {
	for def, s in configSchemaCatalog.structs {
		(def): {
			allScalaFieldsAccepted: _cueConfigDefs[def] & {
				if s.discriminator != _|_ {type: s.discriminator}
				for f in s.fields {(f.name): _}
			}
			noExtraRequiredInCue: _cueConfigDefs[def] & close({
				if s.discriminator != _|_ {type: s.discriminator}
				for f in s.fields if f.required {(f.name): _}
			})
		}
	}
}

// Union checks: every Scala discriminator in RemoteDesc, BackpressureStrategyDesc,
// HealthCheckDesc, and HealthCheckActionDesc unifies with its CUE union.
_unionChecks: {
	remotes: {
		for tag in configSchemaCatalog.unions.Remote {
			(tag): #Remote & {type: tag, ...}
		}
	}
	backpressure: {
		for tag in configSchemaCatalog.unions.BackpressureStrategy {
			(tag): #BackpressureStrategy & {type: tag, ...}
		}
	}
	healthCheck: {
		for tag in configSchemaCatalog.unions.HealthCheck {
			(tag): #HealthCheck & {type: tag, ...}
		}
	}
	healthCheckAction: {
		for tag in configSchemaCatalog.unions.HealthCheckAction {
			(tag): #HealthCheckAction & {type: tag, ...}
		}
	}
}

configChecks: {
	[string]: true

	// @invariant: C1, every CUE config definition has a matching Scala descriptor in configSchemaCatalog.
	for def, _ in _cueConfigDefs {
		"C1 \(def): CUE config schema backed by Scala descriptor": configSchemaCatalog.structs[def].cueDef == def
	}

	// @invariant: C2, every Scala config descriptor has a matching CUE definition in _cueConfigDefs.
	for def, _ in configSchemaCatalog.structs {
		"C2 \(def): Scala descriptor mapped to CUE config schema": _cueConfigDefs[def] != _|_
	}

	// @invariant: C3, every Scala enum value unifies with its corresponding CUE enum type.
	for enumDef, values in configSchemaCatalog.enums
	for v in values {
		"C3 \(enumDef).\(v): Scala enum value accepted by CUE schema": (v & _enumConstraints[enumDef]) == v
	}

	// @invariant: C4, #LobsterConfig requires only `remote`; all other root keys have Scala defaults.
	let RootRequired = [for f in configSchemaCatalog.structs["#LobsterConfig"].fields if f.required {f.name}]
	"C4: #LobsterConfig requires only remote": len(RootRequired) == 1 && list.Contains(RootRequired, "remote")
}
