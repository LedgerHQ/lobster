// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Cogen invariants verified against L1 remote facts extracted by LobsterKbExportSpec.
// @ref: @/polaris/kb/remotes/remotes.gen.cue
// @ref: @/polaris/generator/LobsterKbExportSpec.scala
package remotes

import "list"

// Known TOML remote discriminators matching #Remote in remote.cue.
_knownRemoteTypes: [
	"Backpressure",
	"Cache",
	"Deny",
	"FallBack",
	"HttpEndpoint",
	"Instrumented",
	"JrpcFailover",
	"LoadBalancer",
	"MethodFilter",
	"Mirror",
	"OutlierDetection",
	"QueryParamSwitch",
	"Ref",
	"Rewrite",
	"Switch",
	"WsEndpoint",
]

remoteChecks: {
	[string]: true

	// @invariant: R1, every Scala RemoteDesc type is declared in the #Remote CUE schema.
	for name, _ in remotesCatalog.remotes {
		"R1 \(name): remote type exists in #Remote schema": list.Contains(_knownRemoteTypes, name)
	}

	// @invariant: R2, every #Remote CUE schema type is extracted from Scala RemoteDesc.
	for name in _knownRemoteTypes {
		"R2 \(name): schema type extracted from Scala RemoteDesc": remotesCatalog.remotes[name].tomlType == name
	}

	// @invariant: R3, every remote has a documented guide in remoteGuides.
	for name, _ in remotesCatalog.remotes {
		"R3 \(name): remote has portal guide": remoteGuides[name].summary != ""
	}

	// @invariant: R4, no orphan remote guide exists without a matching Scala RemoteDesc.
	for name, _ in remoteGuides {
		"R4 \(name): guide matches a Scala RemoteDesc": remotesCatalog.remotes[name].tomlType == name
	}

	// @invariant: R5, Deny is always healthy; LoadBalancer and FallBack are healthy when any child is healthy.
	"R5a: Deny health is AlwaysEnabled":         remotesCatalog.remotes.Deny.healthSemantics == "AlwaysEnabled"
	"R5b: LoadBalancer health is AnyOfChildren": remotesCatalog.remotes.LoadBalancer.healthSemantics == "AnyOfChildren"
	"R5c: FallBack health is AnyOfChildren":     remotesCatalog.remotes.FallBack.healthSemantics == "AnyOfChildren"
	"R5d: Mirror health follows primary only":   remotesCatalog.remotes.Mirror.healthSemantics == "PrimaryOnly"

	// @invariant: R6, single-child decorators delegate health check to their wrapped remote.
	for name in ["Rewrite", "Instrumented", "Cache", "Backpressure", "MethodFilter"] {
		"R6 \(name): decorator delegates health to child": remotesCatalog.remotes[name].healthSemantics == "DelegatesToChild"
	}

	// @invariant: R7, every remote requires a name.
	for kind, r in remotesCatalog.remotes {
		"R7 \(kind): remote requires a name": list.Contains(r.fields, {name: "name", scalaType: "String", required: true})
	}

	// @invariant: R8, Deny has no other configuration fields.
	"R8: Deny takes only a name": len(remotesCatalog.remotes.Deny.fields) == 1
}
