// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Pure CUE cogen invariants verifying polaris/kb/config/*.cue against Scala config descriptors.
// @ref: @/polaris/kb/config/schema.gen.cue
// @ref: @/polaris/generator/ConfigSchemaExportSpec.scala
package config

import "list"

// Closes any CUE #Def to the exact set of required and optional fields extracted from Scala.
// Even if an extra optional field (e.g. `extra?: string`) were added by mistake in CUE,
// unifying with `_#CloseToScala` ensures no config can ever pass a field absent from Scala.
_#CloseToScala: {
	#spec: #ConfigStructFact
	out: close({
		if #spec.discriminator != _|_ {type: #spec.discriminator}
		for f in #spec.fields if f.required {(f.name): _}
		for f in #spec.fields if !f.required {(f.name)?: _}
	})
}

#LobsterConfig:    (_#CloseToScala & {#spec: configSchemaCatalog.structs["#LobsterConfig"]}).out
#Topology:         (_#CloseToScala & {#spec: configSchemaCatalog.structs["#Topology"]}).out
#Frontend:         (_#CloseToScala & {#spec: configSchemaCatalog.structs["#Frontend"]}).out
#RpcErrorLog:      (_#CloseToScala & {#spec: configSchemaCatalog.structs["#RpcErrorLog"]}).out
#CacheBudget:      (_#CloseToScala & {#spec: configSchemaCatalog.structs["#CacheBudget"]}).out
#UserAgent:        (_#CloseToScala & {#spec: configSchemaCatalog.structs["#UserAgent"]}).out
#WeightedRemote:   (_#CloseToScala & {#spec: configSchemaCatalog.structs["#WeightedRemote"]}).out
#SwitchBranch:     (_#CloseToScala & {#spec: configSchemaCatalog.structs["#SwitchBranch"]}).out
#QueryParamBranch: (_#CloseToScala & {#spec: configSchemaCatalog.structs["#QueryParamBranch"]}).out
#HttpEndpoint:     (_#CloseToScala & {#spec: configSchemaCatalog.structs["#HttpEndpoint"]}).out
#WsEndpoint:       (_#CloseToScala & {#spec: configSchemaCatalog.structs["#WsEndpoint"]}).out
#LoadBalancer:     (_#CloseToScala & {#spec: configSchemaCatalog.structs["#LoadBalancer"]}).out
#FallBack:         (_#CloseToScala & {#spec: configSchemaCatalog.structs["#FallBack"]}).out
#JrpcFailover:     (_#CloseToScala & {#spec: configSchemaCatalog.structs["#JrpcFailover"]}).out
#Switch:           (_#CloseToScala & {#spec: configSchemaCatalog.structs["#Switch"]}).out
#QueryParamSwitch: (_#CloseToScala & {#spec: configSchemaCatalog.structs["#QueryParamSwitch"]}).out
#Rewrite:          (_#CloseToScala & {#spec: configSchemaCatalog.structs["#Rewrite"]}).out
#Instrumented:     (_#CloseToScala & {#spec: configSchemaCatalog.structs["#Instrumented"]}).out
#Cache:            (_#CloseToScala & {#spec: configSchemaCatalog.structs["#Cache"]}).out
#Coalesce:         (_#CloseToScala & {#spec: configSchemaCatalog.structs["#Coalesce"]}).out
#Backpressure:     (_#CloseToScala & {#spec: configSchemaCatalog.structs["#Backpressure"]}).out
#Deny:             (_#CloseToScala & {#spec: configSchemaCatalog.structs["#Deny"]}).out
#MethodFilter:     (_#CloseToScala & {#spec: configSchemaCatalog.structs["#MethodFilter"]}).out
#RefreshConfig:    (_#CloseToScala & {#spec: configSchemaCatalog.structs["#RefreshConfig"]}).out
#TokenBucket:      (_#CloseToScala & {#spec: configSchemaCatalog.structs["#TokenBucket"]}).out

// Narrow every CUE enum definition to the exact Scala enum values (prevents extra values in CUE).
#Telemetry:          or(configSchemaCatalog.enums["#Telemetry"])
#ParserMode:         or(configSchemaCatalog.enums["#ParserMode"])
#Version:            or(configSchemaCatalog.enums["#Version"])
#RoutingMode:        or(configSchemaCatalog.enums["#RoutingMode"])
#SwitchHealthMode:   or(configSchemaCatalog.enums["#SwitchHealthMode"])
#FailoverHealthMode: or(configSchemaCatalog.enums["#FailoverHealthMode"])
#MethodFilterMode:   or(configSchemaCatalog.enums["#MethodFilterMode"])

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
