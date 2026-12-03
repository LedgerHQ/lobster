// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: /developer/ — Developer guide: architecture, Remote algebra, build/test, adding a remote, Polaris KB workflow.
package routes

import (
	pportal "ledger.com/polaris/portal"
	"ledger.com/lobster/polaris/portal/components"
	"ledger.com/lobster/polaris/portal/content"
)

#Developer: {
	let Intro = components.#Written & {
		e:    content.prose.developer
		#key: "dev-intro"
		#refs: [
			"cue://ledger.com/lobster/polaris/components/lobster/remotesCatalog",
			"cue://ledger.com/lobster/polaris/components/lobster/remoteChecks",
		]
	}

	page: pportal.#DocPage & {
		slug:        "developer"
		title:       "Developer Guide"
		description: "Modules, build commands, and how to add a remote."
		footer:      Intro.footer
		blocks: [
			for b in Intro.blocks {b},
			{
				key:  "dev-arch-group"
				refs: []
				group: {
					title: "Core modules"
					blocks: [
						{
							key:  "dev-arch-table"
							refs: []
							table: {
								columns: ["Module", "Role", "Source"]
								rows: [
									["`Remote`", "Core trait: `apply(req: RPCRequest): Stream[IO, ResponseFrame]` and `healthCheck: Check`.", (components.#SrcLink & {#src: "src/main/scala/lobster/Remote.scala"}).out],
									["`RemoteDesc`", "Sealed configuration AST for every remote.", (components.#SrcLink & {#src: "src/main/scala/lobster/desc/RemoteDesc.scala"}).out],
									["`config.toml`", "TOML codecs, `${ENV_VAR}` substitution, and parse-time checks.", (components.#SrcLink & {#src: "src/main/scala/lobster/config/toml.scala"}).out],
									["`SimpleInterpreter`", "Builds a `RemoteDesc` tree into a `Resource[IO, Remote]` and memoizes `Ref` nodes.", (components.#SrcLink & {#src: "src/main/scala/lobster/SimpleInterpreter.scala"}).out],
									["`MultiInterpreter`", "Builds all frontends, wraps each in `Layer.Frontend` metrics, and splits HTTP and WebSocket routes.", (components.#SrcLink & {#src: "src/main/scala/lobster/MultiInterpreter.scala"}).out],
									["`ResponseFrame`", "Streaming JSON-RPC frames with `IDContext` byte offsets.", (components.#SrcLink & {#src: "src/main/scala/lobster/ResponseFrame.scala"}).out],
									["`NonBlockingJsonScanner`", "Jackson non-blocking byte scanner for `id`, `result`, and `error` offsets.", (components.#SrcLink & {#src: "src/main/scala/lobster/scanner/NonBlockingJsonScanner.scala"}).out],
									["`LobsterServer`", "http4s Ember HTTP, WebSocket, and admin servers.", (components.#SrcLink & {#src: "src/main/scala/lobster/LobsterServer.scala"}).out],
								]
							}
						},
					]
				}
			},
			{
				key:  "dev-commands-group"
				refs: []
				group: {
					title: "Daily commands"
					blocks: [{
						key:  "dev-commands-code"
						refs: []
						code: {
							lang: "bash"
							text: """
								# Format, compile, and regenerate config/gen/*.toml
								sbt '; scalafmtAll ; Test/compile ; scalafmtAll'

								# Run unit and integration tests
								sbt test

								# Run Polaris L1 KB drift test
								sbt "testOnly lobster.polaris.LobsterKbExportSpec"

								# Regenerate remotes.export.cue and server.export.cue
								mise run gen:lobster-kb

								# Validate CUE schemas, rules, and examples
								mise run vet

								# Rebuild search index and serve portal
								mise run polaris:index
								mise run portal:serve
								"""
						}
					}]
				}
			},
			{
				key:  "dev-add-remote-group"
				refs: ["cue://ledger.com/lobster/polaris/components/lobster/remoteChecks"]
				group: {
					title: "Add a new remote"
					blocks: [
						{
							key:  "dev-add-remote-hint"
							refs: ["cue://ledger.com/lobster/polaris/components/lobster/remoteChecks"]
							hint: {
								style: "warning"
								title: "CI gate"
								md:    "Rules `R1`–`R8` in `remotes.rules.cue` require a CUE schema, live health test, TOML test, and guide for each remote."
							}
						},
						{
							key:  "dev-add-remote-steps"
							refs: []
							steps: [
								{
									title: "Add the AST case and TOML codec"
									blocks: [{
										key:  "dev-step-1"
										refs: []
										md:   "Add the case class in `src/main/scala/lobster/desc/RemoteDesc.scala`. Register its discriminator in `src/main/scala/lobster/config/toml.scala`."
									}]
								},
								{
									title: "Implement Remote and wire SimpleInterpreter"
									blocks: [{
										key:  "dev-step-2"
										refs: []
										md:   "Implement `Remote` in `src/main/scala/lobster/remotes/`. Wire it in `SimpleInterpreter.scala` and add unit tests."
									}]
								},
								{
									title: "Update the CUE schema and guide"
									blocks: [{
										key:  "dev-step-3"
										refs: []
										md:   "Add the type in `remote.cue`, add its name to `_knownRemoteTypes` in `remotes.rules.cue`, and write its guide in `remotes.guides.cue`."
									}]
								},
								{
									title: "Regenerate and validate"
									blocks: [{
										key:  "dev-step-4"
										refs: []
										code: {
											lang: "bash"
											text: """
												mise run gen:lobster-kb
												sbt "testOnly lobster.polaris.LobsterKbExportSpec"
												mise run vet
												mise run portal:build
												"""
										}
									}]
								},
							]
						},
					]
				}
			},
		]
	}
}
