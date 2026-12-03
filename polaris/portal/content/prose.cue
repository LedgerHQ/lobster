// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Reviewed prose for the Lobster portal in Simple English, anchored to verified repo files.
package content

import pportal "ledger.com/polaris/portal"

prose: [string]: pportal.#Prose

prose: {
	overview: {
		text: """
			Lobster is a JSON-RPC proxy server written in Scala 3.
			You build a proxy as a tree of `Remote` nodes.
			Lobster reads the topology from a TOML configuration file.

			Scala tests extract every fact on this portal from the source code.
			`cue vet` and `sbt test` stop drift before merge.
			"""
		about: [
			"src/main/scala/lobster/Lobster.scala",
			"src/main/scala/lobster/desc/RemoteDesc.scala",
			"src/test/scala/lobster/polaris/LobsterKbExportSpec.scala",
		]
		reviewedAt: "2026-12-03"
	}

	quickstart: {
		text: """
			Use this procedure to run Lobster on your machine.
			You build the JAR, write a TOML configuration, validate it, and send a JSON-RPC request.
			"""
		about: [
			"build.sbt",
			"config/simple.cue",
			"src/main/scala/lobster/Lobster.scala",
			"src/main/scala/lobster/LobsterServer.scala",
		]
		reviewedAt: "2026-12-03"
	}

	remotes: {
		text: """
			A Lobster topology is a tree of `Remote` nodes.
			You declare backends under `[remote.backends]` and expose paths under `[remote.frontends]`.
			Select a remote to read its configuration fields, behavior, and source code.
			"""
		about: [
			"src/main/scala/lobster/desc/RemoteDesc.scala",
			"src/main/scala/lobster/SimpleInterpreter.scala",
			"polaris/components/lobster/remote.cue",
		]
		reviewedAt: "2026-12-03"
	}

	developer: {
		text: """
			Lobster runs on Scala 3.10, Cats Effect 3, fs2, and http4s Ember.
			Responses stream as `Stream[IO, ResponseFrame]` without full buffering in memory.
			This page lists the main modules, daily commands, and the steps to add a remote.
			"""
		about: [
			"build.sbt",
			"src/main/scala/lobster/Remote.scala",
			"src/main/scala/lobster/SimpleInterpreter.scala",
			"src/main/scala/lobster/MultiInterpreter.scala",
			"AGENTS.md",
		]
		reviewedAt: "2026-12-03"
	}

	configuration: {
		text: """
			Lobster loads one TOML configuration file at startup.
			Lobster replaces `${ENV_VAR}` placeholders before it parses the file.
			Only `[remote.backends]` and `[remote.frontends]` are required.
			All other keys use the default values from `LobsterDesc`.
			"""
		about: [
			"src/main/scala/lobster/desc/LobsterDesc.scala",
			"src/main/scala/lobster/desc/TopologyDesc.scala",
			"src/main/scala/lobster/config/toml.scala",
			"polaris/components/lobster/lobster.cue",
		]
		reviewedAt: "2026-12-03"
	}

	invariants: {
		text: """
			Each rule in this table runs during `cue vet ./polaris/... -c`.
			The rules compare CUE schemas against facts extracted by `LobsterKbExportSpec`.
			If the code and documentation do not match, CI fails.
			"""
		about: [
			"polaris/components/lobster/remotes.rules.cue",
			"polaris/components/lobster/server.rules.cue",
			"src/test/scala/lobster/polaris/LobsterKbExportSpec.scala",
		]
		reviewedAt: "2026-12-03"
	}
}
