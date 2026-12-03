// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: /configuration/ — Server defaults, admin endpoints, error codes, and OTel metrics catalog (all L1 sourced).
package routes

import (
	pportal "ledger.com/polaris/portal"
	lobster "ledger.com/lobster/polaris/components/lobster"
	"ledger.com/lobster/polaris/portal/components"
	"ledger.com/lobster/polaris/portal/content"
)

#Configuration: {
	let Intro = components.#Written & {
		e:    content.prose.configuration
		#key: "cfg-intro"
		#refs: [
			"cue://ledger.com/lobster/polaris/components/lobster/serverCatalog",
		]
	}

	let D = lobster.serverCatalog.defaults

	page: pportal.#DocPage & {
		slug:        "configuration"
		title:       "Configuration & Operations"
		description: "Server defaults, admin probes, error codes, and OpenTelemetry metrics."
		footer:      Intro.footer
		blocks: [
			for b in Intro.blocks {b},
			{
				key:  "cfg-defaults-group"
				refs: ["cue://ledger.com/lobster/polaris/components/lobster/serverCatalog.defaults"]
				group: {
					title: "Server defaults (`LobsterDesc`)"
					blocks: [{
						key:  "cfg-defaults-table"
						refs: ["cue://ledger.com/lobster/polaris/components/lobster/serverCatalog.defaults"]
						table: {
							columns: ["Key", "Default", "Role"]
							rows: [
								["`host`", "`\(D.host)`", "Main server bind address."],
								["`port`", "`\(D.port)`", "Main HTTP and WebSocket port."],
								["`adminHost`", "`\(D.adminHost)`", "Admin server bind address."],
								["`adminPort`", "`\(D.adminPort)`", "Admin probes and flowchart port."],
								["`log`", "`\(D.log)`", "Minimum log level (`TRACE` to `FATAL`)."],
								["`telemetry`", "`\(D.telemetry)`", "Telemetry mode (`Yes`, `No`, or `LoadTest`)."],
								["`parsing`", "`\(D.parsing)`", "Request parser mode (`Strict` or `Lenient`)."],
								["`cache.maxBytes`", "`\(D.cacheMaxBytes)` (64 MiB)", "Global byte budget for response caches."],
								["`maxIncomingBatchSize`", "`\(D.maxIncomingBatchSize)`", "Maximum calls per incoming JSON-RPC batch."],
							]
						}
					}]
				}
			},
			{
				key:  "cfg-admin-group"
				refs: ["cue://ledger.com/lobster/polaris/components/lobster/serverCatalog.adminEndpoints"]
				group: {
					title: "Admin endpoints"
					blocks: [{
						key:  "cfg-admin-table"
						refs: ["cue://ledger.com/lobster/polaris/components/lobster/serverCatalog.adminEndpoints"]
						table: {
							columns: ["Method", "Path", "Scope", "Description", "Source"]
							rows: [for a in lobster.serverCatalog.adminEndpoints {
								cells: [
									{badge: a.method, tone: "info"},
									"`\(a.path)`",
									{badge: a.scope, tone: "muted"},
									a.description,
									(components.#SrcLink & {#src: a.source}).out,
								]
							}]
						}
					}]
				}
			},
			{
				key:  "cfg-errors-group"
				refs: ["cue://ledger.com/lobster/polaris/components/lobster/serverCatalog.errorCodes"]
				group: {
					title: "JSON-RPC error codes (`JrpcErrors`)"
					blocks: [{
						key:  "cfg-errors-table"
						refs: ["cue://ledger.com/lobster/polaris/components/lobster/serverCatalog.errorCodes"]
						table: {
							columns: ["Name", "Code", "Origin", "Source"]
							rows: [for e in lobster.serverCatalog.errorCodes {
								let Tone = [if e.origin == "lobster" {"high"}, "info"][0]
								cells: [
									"`\(e.name)`",
									"`\(e.code)`",
									{badge: e.origin, tone: Tone},
									(components.#SrcLink & {#src: e.source}).out,
								]
							}]
						}
					}]
				}
			},
			{
				key:  "cfg-metrics-group"
				refs: ["cue://ledger.com/lobster/polaris/components/lobster/serverCatalog.metrics"]
				group: {
					title: "OpenTelemetry metrics"
					blocks: [
						{
							key:  "cfg-metrics-filter"
							refs: []
							filter: {
								facet:   "kind"
								label:   "Instrument"
								options: ["counter", "gauge", "observableGauge", "histogram"]
							}
						},
						{
							key:    "cfg-metrics-search"
							refs:   []
							search: {placeholder: "Filter metrics by name or description..."}
						},
						{
							key:  "cfg-metrics-table"
							refs: ["cue://ledger.com/lobster/polaris/components/lobster/serverCatalog.metrics"]
							table: {
								columns: ["Metric", "Kind", "Unit", "Description", "Source"]
								rows: [for m in lobster.serverCatalog.metrics {
									cells: [
										"`\(m.name)`",
										{badge: m.kind, tone: components.#MetricKindTone[m.kind]},
										"`\(m.unit)`",
										m.description,
										(components.#SrcLink & {#src: m.source}).out,
									]
									facets: kind: m.kind
								}]
							}
						},
					]
				}
			},
		]
	}
}
