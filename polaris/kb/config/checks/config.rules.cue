// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Pure CUE cogen invariants verifying unmodified polaris/kb/config/*.cue schemas against Scala descriptors.
// @why: Lives in its own package so rules inspect the independent hand-written definitions without mutating them
//       or blocking config/ TOML generation before regeneration.
// @ref: @/polaris/kb/config/checks/schema.gen.cue
// @ref: @/polaris/generator/ConfigSchemaExportSpec.scala
package checks

import (
	"list"
	cfg "ledger.com/lobster/polaris/kb/config"
)

// Every hand-written CUE config struct definition under polaris/kb/config/.
_cueConfigDefs: {
	"#LobsterConfig":      cfg.#LobsterConfig
	"#Topology":           cfg.#Topology
	"#Frontend":           cfg.#Frontend
	"#RpcErrorLog":        cfg.#RpcErrorLog
	"#UserAgent":          cfg.#UserAgent
	"#SamplerConfig":      cfg.#SamplerConfig
	"#WireRequest":        cfg.#WireRequest
	"#AlwaysEnabled":      cfg.#AlwaysEnabled
	"#AlwaysDisabled":     cfg.#AlwaysDisabled
	"#Periodic":           cfg.#Periodic
	"#CheckHttp":          cfg.#CheckHttp
	"#CheckJrpc":          cfg.#CheckJrpc
	"#CheckJrpcWs":        cfg.#CheckJrpcWs
	"#WeightedRemote":     cfg.#WeightedRemote
	"#SwitchBranch":       cfg.#SwitchBranch
	"#QueryParamBranch":   cfg.#QueryParamBranch
	"#ParamBranch":        cfg.#ParamBranch
	"#HttpEndpoint":       cfg.#HttpEndpoint
	"#WsEndpoint":         cfg.#WsEndpoint
	"#LoadBalancer":       cfg.#LoadBalancer
	"#WeightedRoundRobin": cfg.#WeightedRoundRobin
	"#PeakEwma":           cfg.#PeakEwma
	"#FallBack":           cfg.#FallBack
	"#Mirror":             cfg.#Mirror
	"#JrpcFailover":       cfg.#JrpcFailover
	"#Switch":             cfg.#Switch
	"#QueryParamSwitch":   cfg.#QueryParamSwitch
	"#ParamSwitch":        cfg.#ParamSwitch
	"#Rewrite":            cfg.#Rewrite
	"#Instrumented":       cfg.#Instrumented
	"#Cache":              cfg.#Cache
	"#Backpressure":       cfg.#Backpressure
	"#OutlierDetection":   cfg.#OutlierDetection
	"#Memory":             cfg.#Memory
	"#Postgresql":         cfg.#Postgresql
	"#Store":              cfg.#Store
	"#StoreBackpressure":  cfg.#StoreBackpressure
	"#Deny":               cfg.#Deny
	"#MethodFilter":       cfg.#MethodFilter
	"#RefreshConfig":      cfg.#RefreshConfig
	"#TokenBucket":        cfg.#TokenBucket
}

_enumConstraints: {
	"#Telemetry":          cfg.#Telemetry
	"#ParserMode":         cfg.#ParserMode
	"#Version":            cfg.#Version
	"#RoutingMode":        cfg.#RoutingMode
	"#SwitchHealthMode":   cfg.#SwitchHealthMode
	"#FailoverHealthMode": cfg.#FailoverHealthMode
	"#MethodFilterMode":   cfg.#MethodFilterMode
}

// Structural unification checks evaluated unconditionally by `cue vet ./polaris/... -c`:
// 1. Scala -> CUE: every field on every Scala descriptor is allowed by the unmodified CUE #Def.
//    Removing a field like `exposeUpstreamHeader?: bool` from lobster.cue immediately fails `cue vet`.
// 2. CUE -> Scala: closing the struct with only Scala-required fields still unifies with #Def
//    (catches any extra required field in CUE).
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
// HealthCheckDesc, and HealthCheckActionDesc unifies with its unmodified CUE union.
_unionChecks: {
	remotes: {
		for tag in configSchemaCatalog.unions.Remote {
			(tag): cfg.#Remote & {type: tag, ...}
		}
	}
	store: {
		for tag in configSchemaCatalog.unions.StoreStrategy {
			(tag): cfg.#StoreStrategy & {type: tag, ...}
		}
	}
	backpressure: {
		for tag in configSchemaCatalog.unions.BackpressureStrategy {
			(tag): cfg.#BackpressureStrategy & {type: tag, ...}
		}
	}
	loadBalancer: {
		for tag in configSchemaCatalog.unions.LoadBalancerStrategy {
			(tag): cfg.#LoadBalancerStrategy & {type: tag, ...}
		}
	}
	healthCheck: {
		for tag in configSchemaCatalog.unions.HealthCheck {
			(tag): cfg.#HealthCheck & {type: tag, ...}
		}
	}
	healthCheckAction: {
		for tag in configSchemaCatalog.unions.HealthCheckAction {
			(tag): cfg.#HealthCheckAction & {type: tag, ...}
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

	// @invariant: C5, every tagged variant has a field projection, even when only `type` is present.
	for union, tags in configSchemaCatalog.unions
	for tag in tags {
		"C5 \(union).\(tag): variant has a config struct": configSchemaCatalog.structs["#\(tag)"].discriminator == tag
	}

	// @invariant: C6, only unnamed backend definitions take their name from the key.
	let Sample = cfg.#Topology & {
		backends: {
			blocked: {type: "Deny"}
			node:    {type: "HttpEndpoint", name: "primary", uri: "http://node:8545"}
			alias:   "node"
		}
		frontends: {}
	}
	"C6a: backend name defaults to its key": Sample.backends.blocked.name == "blocked"
	"C6b: explicit name takes precedence":   Sample.backends.node.name == "primary"
	"C6c: reference keeps its target key":   Sample.backends.alias == "node"
}
