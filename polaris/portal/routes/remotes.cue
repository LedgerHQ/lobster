// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: /remotes/ — Filterable catalog of all Lobster remotes, with one child page per remote.
package routes

import (
	pportal "ledger.com/polaris/portal"
	lobster "ledger.com/lobster/polaris/components/lobster"
	"ledger.com/lobster/polaris/portal/components"
	"ledger.com/lobster/polaris/portal/content"
)

#Remotes: {
	let Intro = components.#Written & {
		e:    content.prose.remotes
		#key: "remotes-intro"
		#refs: [
			"cue://ledger.com/lobster/polaris/components/lobster/remotesCatalog",
			"cue://ledger.com/lobster/polaris/components/lobster/remoteGuides",
		]
	}

	let AllRemotes = [for _, r in lobster.remotesCatalog.remotes {r}]

	page: pportal.#DocPage & {
		slug:        "remotes"
		title:       "All Remotes"
		description: "Every Remote node in Lobster."
		footer:      Intro.footer
		blocks: [
			for b in Intro.blocks {b},
			{
				key:  "remotes-stats"
				refs: ["cue://ledger.com/lobster/polaris/components/lobster/remotesCatalog"]
				stats: [
					{label: "Remotes", value: len(AllRemotes), tone: "info"},
					{label: "Leaf transports", value: len([for r in AllRemotes if r.category == "leaf" {r}]), tone: "accepted"},
					{label: "Combinators", value: len([for r in AllRemotes if r.category != "leaf" && r.category != "reference" {r}]), tone: "medium"},
				]
			},
			{
				key:  "remotes-filter"
				refs: []
				filter: {
					facet:   "category"
					label:   "Category"
					options: components.#CategoryOrder
				}
			},
			{
				key:    "remotes-search"
				refs:   []
				search: {placeholder: "Filter remotes..."}
			},
			{
				key: "remotes-table"
				refs: [
					"cue://ledger.com/lobster/polaris/components/lobster/remotesCatalog",
					"cue://ledger.com/lobster/polaris/components/lobster/remoteGuides",
				]
				table: {
					columns: ["Remote", "Category", "Health", "Summary", "Source"]
					rows: [for name, r in lobster.remotesCatalog.remotes {
						cells: [
							"[`\(r.tomlType)`](/remotes/\(r.slug)/)",
							{badge: r.category, tone: components.#CategoryTone[r.category]},
							{badge: r.healthSemantics, tone: components.#HealthTone[r.healthSemantics]},
							lobster.remoteGuides[name].summary,
							(components.#SrcLink & {#src: r.source}).out,
						]
						facets: category: r.category
					}]
				}
			},
		]
		pages: [for name, _ in lobster.remotesCatalog.remotes {(#RemotePage & {#name: name}).page}]
	}
}
