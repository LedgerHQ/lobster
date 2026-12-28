// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Pure CUE renderer converting any #Topology into valid Mermaid v11 flowchart LR syntax.
// @ref: @/polaris/kb/config/lobster.cue
// @ref: @/polaris/kb/config/remote.cue
@experiment(try)

package components

import "strings"

// Converts a #Topology (frontends + named backends) into a valid Mermaid v11 flowchart LR string.
#TopologyMermaid: {
	#topology: _

	_feNodes: [for k, fe in #topology.frontends {
		let Id = "fe_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
		let H = [try {"HTTP \(fe.httpPath?)"}, ""][0]
		let W = [try {"WS \(fe.wsPath?)"}, ""][0]
		let Parts = [if H != "" {H}, if W != "" {W}]
		let L = strings.Replace(strings.Replace(strings.Join(Parts, " · "), "\"", "'", -1), "|", " / ", -1)
		"\(Id)([\"\(L)\"])"
	}]

	_feEdges: [for k, fe in #topology.frontends {
		let From = "fe_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
		let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(fe.remote, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
		"\(From) --> \(To)"
	}]

	_beNodes: [for k, b in #topology.backends {
		let Id = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
		let T = b.type
		let Raw = [
			if T == "HttpEndpoint" {"HttpEndpoint: \(b.name)"},
			if T == "WsEndpoint" {"WsEndpoint: \(b.name)"},
			if T == "LoadBalancer" {"LoadBalancer"},
			if T == "FallBack" {"FallBack"},
			if T == "JrpcFailover" {"JrpcFailover"},
			if T == "Switch" {"Switch"},
			if T == "QueryParamSwitch" {"QueryParamSwitch: \(b.key)"},
			if T == "ParamSwitch" {"ParamSwitch: \(b.path)"},
			if T == "Rewrite" {"Rewrite"},
			if T == "Instrumented" {"Instrumented: \(b.name)"},
			if T == "Cache" {"Cache (\(b.ttl))"},
			if T == "Backpressure" {"Backpressure (\(b.strategy.capacity) / \(b.strategy.refresh.interval))"},
			if T == "OutlierDetection" {"OutlierDetection"},
			if T == "Memory" {"Memory (\(b.maxBytes) bytes)"},
			if T == "Postgresql" {"Postgresql: \(b.name)"},
			if T == "MethodFilter" {"MethodFilter (\(b.mode))"},
			if T == "Deny" {"Deny (-32601)"},
			k,
		][0]
		let L = strings.Replace(strings.Replace(Raw, "\"", "'", -1), "|", " / ", -1)
		let Shape = [
			if T == "LoadBalancer" || T == "Switch" || T == "QueryParamSwitch" || T == "ParamSwitch" || T == "FallBack" || T == "JrpcFailover" {
				"\(Id){\"\(L)\"}"
			},
			"\(Id)[\"\(L)\"]",
		][0]
		Shape
	}]

	_beEdges: [
		for k, b in #topology.backends if b.type == "LoadBalancer" for br in b.remotes {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let Target = [try {br.remote}, br][0]
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(Target, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let Edge = [try {"\(From) -->|\"weight \(br.weight)\"| \(To)"}, "\(From) --> \(To)"][0]
			Edge
		},
		for k, b in #topology.backends if b.type == "Switch" for br in b.remotes {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(br.remote, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let L = strings.Replace(strings.Replace(br.name, "\"", "'", -1), "|", " / ", -1)
			"\(From) -->|\"\(L)\"| \(To)"
		},
		for k, b in #topology.backends if b.type == "Switch" {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(b.default, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			"\(From) -->|\"default\"| \(To)"
		},
		for k, b in #topology.backends if b.type == "QueryParamSwitch" for br in b.remotes {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(br.remote, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let L = strings.Replace(strings.Replace("\(b.key)=\(br.value)", "\"", "'", -1), "|", " / ", -1)
			"\(From) -->|\"\(L)\"| \(To)"
		},
		for k, b in #topology.backends if b.type == "QueryParamSwitch" {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(b.default, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			"\(From) -->|\"default\"| \(To)"
		},
		for k, b in #topology.backends if b.type == "ParamSwitch" for br in b.remotes {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(br.remote, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let L = strings.Replace(strings.Replace("\(b.path)=\(br.value)", "\"", "'", -1), "|", " / ", -1)
			"\(From) -->|\"\(L)\"| \(To)"
		},
		for k, b in #topology.backends if b.type == "ParamSwitch" {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(b.default, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			"\(From) -->|\"default\"| \(To)"
		},
		for k, b in #topology.backends if b.type == "FallBack" || b.type == "JrpcFailover" {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let P = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(b.primary, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			"\(From) -->|\"primary\"| \(P)"
		},
		for k, b in #topology.backends if b.type == "FallBack" || b.type == "JrpcFailover" {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let F = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(b.fallback, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			"\(From) -->|\"fallback\"| \(F)"
		},
		for k, b in #topology.backends if b.type == "Cache" {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(b.remote, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			"\(From) -->|\"caches\"| \(To)"
		},
		for k, b in #topology.backends if b.type == "Cache" if (b.store & string) != _|_ {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(b.store, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			"\(From) -->|\"stores in\"| \(To)"
		},
		for k, b in #topology.backends if b.type == "Backpressure" || b.type == "OutlierDetection" {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(b.remote, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			"\(From) -->|\"guards\"| \(To)"
		},
		for k, b in #topology.backends if b.type == "MethodFilter" {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(b.remote, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let L = strings.Replace(strings.Replace(strings.Join(b.methods, ", "), "\"", "'", -1), "|", " / ", -1)
			"\(From) -->|\"\(L)\"| \(To)"
		},
		for k, b in #topology.backends if b.type == "Rewrite" {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(b.remote, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			"\(From) -->|\"rewrites\"| \(To)"
		},
		for k, b in #topology.backends if b.type == "Instrumented" {
			let From = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(k, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			let To = "n_" + strings.Replace(strings.Replace(strings.Replace(strings.Replace(b.remote, "-", "_", -1), "/", "_", -1), ".", "_", -1), " ", "_", -1)
			"\(From) -->|\"instruments\"| \(To)"
		},
	]

	_lines: [
		"flowchart LR",
		for l in _feNodes {"  \(l)"},
		for l in _beNodes {"  \(l)"},
		for l in _feEdges {"  \(l)"},
		for l in _beEdges {"  \(l)"},
	]

	out: strings.Join(_lines, "\n")
}
