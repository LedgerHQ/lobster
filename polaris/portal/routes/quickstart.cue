// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: /quickstart/ — Step-by-step guide to build, configure, validate, and run Lobster.
package routes

import (
	pportal "ledger.com/polaris/portal"
	"ledger.com/lobster/polaris/kb/server"
	"ledger.com/lobster/polaris/portal/components"
	"ledger.com/lobster/polaris/portal/content"
)

#Quickstart: {
	let Intro = components.#Written & {
		e:    content.prose.quickstart
		#key: "qs-intro"
		#refs: [
			"cue://ledger.com/lobster/polaris/kb/server/serverCatalog",
		]
	}

	page: pportal.#DocPage & {
		slug:        "quickstart"
		title:       "Quickstart"
		description: "Build, configure, and run Lobster on your machine."
		footer:      Intro.footer
		blocks: [
			for b in Intro.blocks {b},
			{
				key:  "qs-prereqs"
				refs: []
				hint: {
					style: "info"
					title: "You need"
					md:    "JDK 25 and `sbt`."
				}
			},
			{
				key:  "qs-steps"
				refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog"]
				steps: [
					{
						title: "Build the JAR"
						blocks: [{
							key:  "qs-step-build"
							refs: []
							code: {
								lang: "bash"
								text: "sbt assembly"
							}
						}]
					},
					{
						title: "Write a TOML configuration"
						blocks: [
							{
								key:  "qs-step-config-md"
								refs: []
								md:   "Declare backends under `[remote.backends]` and paths under `[remote.frontends]`. To generate all 18 examples into `config/gen/*.toml`, run `sbt Test/compile`."
							},
							{
								key:  "qs-step-config-toml"
								refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog"]
								code: {
									lang:  "toml"
									title: "proxy.toml"
									text: """
										host = "\(server.serverCatalog.defaults.host)"
										port = \(server.serverCatalog.defaults.port)
										adminHost = "\(server.serverCatalog.defaults.adminHost)"
										adminPort = \(server.serverCatalog.defaults.adminPort)
										log = "\(server.serverCatalog.defaults.log)"
										telemetry = "No"

										[remote.backends]
										node1 = { type = "HttpEndpoint", name = "node1", uri = "http://localhost:8545" }
										node2 = { type = "HttpEndpoint", name = "node2", uri = "http://localhost:8546" }

										[remote.backends.lb]
										type = "LoadBalancer"
										strategy = { type = "WeightedRoundRobin" }
										remotes = [
										  { remote = "node1", weight = 1 },
										  { remote = "node2", weight = 1 },
										]

										[remote.frontends]
										"/" = { httpPath = "/", remote = "lb" }
										"""
								}
							},
						]
					},
					{
						title: "Validate the configuration"
						blocks: [{
							key:  "qs-step-verif"
							refs: []
							code: {
								lang: "bash"
								text: """
									mise run vet
									sbt "testOnly lobster.config.ExamplesParsingTest"
									"""
							}
						}]
					},
					{
						title: "Start Lobster"
						blocks: [{
							key:  "qs-step-run"
							refs: []
							code: {
								lang: "bash"
								text: "java -jar target/lobster-uber.jar proxy.toml"
							}
						}]
					},
					{
						title: "Send a request and inspect probes"
						blocks: [{
							key:  "qs-step-curl"
							refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog"]
							code: {
								lang: "bash"
								text: """
									# JSON-RPC 2.0 call on port \(server.serverCatalog.defaults.port)
									curl -s http://127.0.0.1:\(server.serverCatalog.defaults.port)/ \\
									  -H 'Content-Type: application/json' \\
									  -d '{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}'

									# Health probes on adminPort \(server.serverCatalog.defaults.adminPort)
									curl -i http://127.0.0.1:\(server.serverCatalog.defaults.adminPort)/admin/probes/healthz
									curl -i http://127.0.0.1:\(server.serverCatalog.defaults.adminPort)/admin/probes/health

									# Mermaid flowchart of the topology
									open http://127.0.0.1:\(server.serverCatalog.defaults.adminPort)/admin/flowchart
									"""
							}
						}]
					},
				]
			},
			{
				key:  "qs-examples-group"
				refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog"]
				group: {
					title: "Typed examples"
					blocks: [
						{
							key:  "qs-examples-md"
							refs: []
							md:   "Each file in `config/*.cue` is checked against `#LobsterConfig` and parsed by `ExamplesParsingTest`."
						},
						{
							key:  "qs-examples-table"
							refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog"]
							table: {
								columns: ["Example", "Summary", "Source"]
								rows: [for ex in server.serverCatalog.examples {
									cells: [
										"`\(ex.name)`",
										ex.summary,
										(components.#SrcLink & {#src: ex.cuePath}).out,
									]
								}]
							}
						},
					]
				}
			},
		]
	}
}
