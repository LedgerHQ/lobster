// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: /invariants/ — Live catalog of all CUE cogen rules verified against Scala-extracted L1 facts.
package routes

import (
	pportal "ledger.com/polaris/portal"
	lobster "ledger.com/lobster/polaris/components/lobster"
	"ledger.com/lobster/polaris/portal/components"
	"ledger.com/lobster/polaris/portal/content"
)

_invariantSuites: [
	{suite: "remotes", source: "polaris/components/lobster/remotes.rules.cue", checks: lobster.remoteChecks},
	{suite: "server", source: "polaris/components/lobster/server.rules.cue", checks: lobster.serverChecks},
]

#Invariants: {
	let Intro = components.#Written & {
		e:    content.prose.invariants
		#key: "inv-intro"
		#refs: [
			"cue://ledger.com/lobster/polaris/components/lobster/remoteChecks",
			"cue://ledger.com/lobster/polaris/components/lobster/serverChecks",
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
					"cue://ledger.com/lobster/polaris/components/lobster/remoteChecks",
					"cue://ledger.com/lobster/polaris/components/lobster/serverChecks",
				]
				stats: [
					{label: "Rule suites", value: len(_invariantSuites), tone: "info"},
					{label: "Remote invariants", value: len(lobster.remoteChecks), tone: "accepted"},
					{label: "Server invariants", value: len(lobster.serverChecks), tone: "accepted"},
				]
			},
			{
				key:  "inv-filter"
				refs: []
				filter: {
					facet:   "suite"
					label:   "Suite"
					options: ["remotes", "server"]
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
					"cue://ledger.com/lobster/polaris/components/lobster/remoteChecks",
					"cue://ledger.com/lobster/polaris/components/lobster/serverChecks",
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
