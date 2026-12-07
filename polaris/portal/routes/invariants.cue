// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: /invariants/ — Live catalog of all CUE cogen rules verified against Scala-extracted L1 facts.
package routes

import (
	pportal "ledger.com/polaris/portal"
	cfgchecks "ledger.com/lobster/polaris/kb/config/checks"
	"ledger.com/lobster/polaris/kb/remotes"
	"ledger.com/lobster/polaris/kb/server"
	"ledger.com/lobster/polaris/portal/components"
	"ledger.com/lobster/polaris/portal/content"
)

_invariantSuites: [
	{suite: "config", source: "polaris/kb/config/checks/config.rules.cue", checks: cfgchecks.configChecks},
	{suite: "remotes", source: "polaris/kb/remotes/remotes.rules.cue", checks: remotes.remoteChecks},
	{suite: "server", source: "polaris/kb/server/server.rules.cue", checks: server.serverChecks},
]

#Invariants: {
	let Intro = components.#Written & {
		e:    content.prose.invariants
		#key: "inv-intro"
		#refs: [
			"cue://ledger.com/lobster/polaris/kb/config/checks/configChecks",
			"cue://ledger.com/lobster/polaris/kb/remotes/remoteChecks",
			"cue://ledger.com/lobster/polaris/kb/server/serverChecks",
		]
	}

	page: pportal.#DocPage & {
		slug:        "invariants"
		title:       "Invariants & Rules"
		description: "CUE rules checked against Scala tests."
		footer:      Intro.footer
		blocks: [
			for b in Intro.blocks {b},
			{
				key: "inv-stats"
				refs: [
					"cue://ledger.com/lobster/polaris/kb/config/checks/configChecks",
					"cue://ledger.com/lobster/polaris/kb/remotes/remoteChecks",
					"cue://ledger.com/lobster/polaris/kb/server/serverChecks",
				]
				stats: [
					{label: "Rule suites", value: len(_invariantSuites), tone: "info"},
					{label: "Config invariants", value: len(cfgchecks.configChecks), tone: "accepted"},
					{label: "Remote invariants", value: len(remotes.remoteChecks), tone: "accepted"},
					{label: "Server invariants", value: len(server.serverChecks), tone: "accepted"},
				]
			},
			{
				key:  "inv-filter"
				refs: []
				filter: {
					facet:   "suite"
					label:   "Suite"
					options: ["config", "remotes", "server"]
				}
			},
			{
				key:    "inv-search"
				refs:   []
				search: {placeholder: "Filter invariants..."}
			},
			{
				key: "inv-table"
				refs: [
					"cue://ledger.com/lobster/polaris/kb/config/checks/configChecks",
					"cue://ledger.com/lobster/polaris/kb/remotes/remoteChecks",
					"cue://ledger.com/lobster/polaris/kb/server/serverChecks",
				]
				table: {
					columns: ["Suite", "Invariant", "Status", "Source"]
					rows: [
						for s in _invariantSuites
						for name, _ in s.checks {
							cells: [
								{badge: s.suite, tone: "info"},
								name,
								{badge: "verified", tone: "accepted"},
								(components.#SrcLink & {#src: s.source}).out,
							]
							facets: suite: s.suite
						},
					]
				}
			},
		]
	}
}
