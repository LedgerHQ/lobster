// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: /configuration/ — Config fields, server defaults, admin endpoints, error codes, and OTel metrics.
@experiment(try)

package routes

import (
	pportal "ledger.com/polaris/portal"
	"ledger.com/lobster/polaris/kb/config/checks"
	"ledger.com/lobster/polaris/kb/server"
	"ledger.com/lobster/polaris/portal/components"
	"ledger.com/lobster/polaris/portal/content"
)

#Configuration: {
	let Intro = components.#Written & {
		e:    content.prose.configuration
		#key: "cfg-intro"
		#refs: [
			"cue://ledger.com/lobster/polaris/kb/server/serverCatalog",
		]
	}

	let D = server.serverCatalog.defaults
	let FieldsRef = "cue://ledger.com/lobster/polaris/kb/config/checks/configSchemaCatalog.structs"

	page: pportal.#DocPage & {
		title:       "Configuration"
		description: "Configuration fields, server defaults, admin probes, error codes, and OpenTelemetry metrics."
		footer:      Intro.footer
		blocks: [
			for b in Intro.blocks {b},
			{
				key:  "cfg-defaults-group"
				refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.defaults"]
				group: {
					title: "Server defaults (`LobsterDesc`)"
					blocks: [{
						key:  "cfg-defaults-table"
						refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.defaults"]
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
								["`maxIncomingBatchSize`", "`\(D.maxIncomingBatchSize)`", "Maximum calls per incoming JSON-RPC batch."],
								["`maxResponseBufferBytes`", "`\(D.maxResponseBufferBytes)`", "Maximum bytes to buffer per JSON-RPC response for decoding, failover, caching and batch routing."],
								["`exposeUpstreamHeader`", "`\(D.exposeUpstreamHeader)`", "Include the endpoint name in `X-Lobster-Upstream` for single HTTP responses on all frontends."],
							]
						}
					}, {
						key:  "cfg-response-buffer"
						refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.defaults.maxResponseBufferBytes"]
						md: """
							Lobster resets the byte count for each JSON-RPC response in a batch.
							`maxResponseBufferBytes` does not cap total memory use for the batch.
							With a 64 MiB limit, 100 responses of 10 MiB each are all within the limit.
							A single 70 MiB response exceeds it.

							When calls in one HTTP batch share an upstream request, `Cache` buffers the response for the duplicates.
							If the response exceeds the limit, the first call still receives the response.
							Each duplicate receives a JSON-RPC error with its own ID.
							"""
					}]
				}
			},
			{
				key:  "cfg-fields-group"
				refs: [FieldsRef]
				group: {
					title: "Configuration fields"
					blocks: [{
						key:    "cfg-fields-search"
						refs:   []
						search: {placeholder: "Filter by schema or field name..."}
					}, {
						key:  "cfg-fields-table"
						refs: [FieldsRef]
						table: {
							columns: ["CUE schema", "Field", "Scala type or fixed value", "Required"]
							rows: [
								for def, s in checks.configSchemaCatalog.structs
								for f in [
									try {{name: "type", scalaType: "\"\(s.discriminator?)\"", required: true}},
									for field in s.fields {field},
								] {
									[def, f.name, "`\(f.scalaType)`", [if f.required {"Yes"}, "No"][0]]
								},
							]
						}
					}]
				}
			},
			{
				key:  "cfg-admin-group"
				refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.adminEndpoints"]
				group: {
					title: "Admin endpoints"
					blocks: [{
						key:  "cfg-admin-table"
						refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.adminEndpoints"]
						table: {
							columns: ["Method", "Path", "Scope", "Description"]
							rows: [for a in server.serverCatalog.adminEndpoints {
								cells: [
									{badge: a.method, tone: "info"},
									"`\(a.path)`",
									{badge: a.scope, tone: "muted"},
									a.description,
								]
							}]
						}
					}]
				}
			},
			{
				key:  "cfg-errors-group"
				refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.errorCodes"]
				group: {
					title: "JSON-RPC error codes (`JrpcErrors`)"
					blocks: [{
						key:  "cfg-errors-table"
						refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.errorCodes"]
						table: {
							columns: ["Name", "Code", "Origin"]
							rows: [for e in server.serverCatalog.errorCodes {
								let Tone = [if e.origin == "lobster" {"high"}, "info"][0]
								cells: [
									"`\(e.name)`",
									"`\(e.code)`",
									{badge: e.origin, tone: Tone},
								]
							}]
						}
					}]
				}
			},
			{
				key:  "cfg-metrics-group"
				refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.metrics"]
				group: {
					title: "OpenTelemetry metrics"
					blocks: [
						{
							key:  "cfg-metrics-filter"
							refs: []
							filter: {
								facet:   "kind"
								label:   "Instrument"
								options: ["counter", "upDownCounter", "gauge", "observableGauge", "histogram"]
							}
						},
						{
							key:    "cfg-metrics-search"
							refs:   []
							search: {placeholder: "Filter metrics by name or description..."}
						},
						{
							key:  "cfg-metrics-table"
							refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.metrics"]
							table: {
								columns: ["Metric", "Kind", "Unit", "Description"]
								rows: [for m in server.serverCatalog.metrics {
									cells: [
										"`\(m.name)`",
										{badge: m.kind, tone: components.#MetricKindTone[m.kind]},
										"`\(m.unit)`",
										m.description,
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
