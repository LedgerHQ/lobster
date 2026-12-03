// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: /remotes/<slug>/ — Detailed documentation page for a single Lobster remote.
package routes

import (
	"strings"
	pportal "ledger.com/polaris/portal"
	lobster "ledger.com/lobster/polaris/components/lobster"
	"ledger.com/lobster/polaris/portal/components"
)

#RemotePage: {
	#name!: string
	let R = lobster.remotesCatalog.remotes[#name]
	let G = lobster.remoteGuides[#name]

	let RefUri = "cue://ledger.com/lobster/polaris/components/lobster/remotesCatalog.remotes.\(#name)"
	let GuideUri = "cue://ledger.com/lobster/polaris/components/lobster/remoteGuides.\(#name)"

	let WsBadge = [if R.supportsWs {"Yes"}, "HTTP only"][0]
	let BatchBadge = [if R.supportsBatch {"Yes"}, "Single only"][0]

	let ExampleLinks = [for p in R.exampleConfigs {"- \((components.#SrcLink & {#src: p}).out)"}]

	page: pportal.#DocPage & {
		slug:        R.slug
		title:       R.tomlType
		description: G.summary
		footer:      "Guide reviewed \(G.reviewedAt). Sources: \(strings.Join([for p in G.about {"`\(p)`"}], ", ")). Field list and health semantics extracted by `LobsterKbExportSpec`."
		blocks: [
			{
				key:  "remote-\(R.slug)-header"
				refs: [RefUri]
				hint: {
					style: "info"
					title: "\(R.tomlType) (`\(R.scalaClass)`)"
					md:    "**Category:** `\(R.category)` · **Health:** `\(R.healthSemantics)` · **WebSocket:** \(WsBadge) · **Batches:** \(BatchBadge)"
				}
			},
			{
				key:  "remote-\(R.slug)-summary"
				refs: [GuideUri]
				md:   G.summary
			},
			{
				key:  "remote-\(R.slug)-behavior"
				refs: [GuideUri]
				group: {
					title: "Behavior"
					blocks: [
						{
							key:  "remote-\(R.slug)-behavior-md"
							refs: [GuideUri]
							md:   G.behavior
						},
						{
							key:  "remote-\(R.slug)-when-hint"
							refs: [GuideUri]
							hint: {
								style: "success"
								title: "When to use"
								md:    G.whenToUse
							}
						},
					]
				}
			},
			{
				key:  "remote-\(R.slug)-config"
				refs: [RefUri, GuideUri]
				group: {
					title: "Configuration"
					blocks: [
						if len(R.fields) > 0 {
							key:  "remote-\(R.slug)-fields-table"
							refs: [RefUri]
							table: {
								columns: ["Field", "Scala Type", "Required"]
								rows: [for f in R.fields {
									let ReqBadge = [if f.required {{badge: "required", tone: "high"}}, {badge: "optional", tone: "muted"}][0]
									cells: [
										"`\(f.name)`",
										"`\(f.scalaType)`",
										ReqBadge,
									]
								}]
							}
						},
						if len(R.fields) == 0 {
							key:  "remote-\(R.slug)-no-fields"
							refs: [RefUri]
							md:   "This remote takes no configuration fields beyond `type = \"\(R.tomlType)\"`."
						},
						{
							key:  "remote-\(R.slug)-toml"
							refs: [GuideUri]
							code: {
								lang:  "toml"
								title: "Minimal TOML configuration"
								text:  G.minimalToml
							}
						},
					]
				}
			},
			{
				key:  "remote-\(R.slug)-sources"
				refs: [RefUri]
				group: {
					title: "Code, tests & examples"
					blocks: [
						{
							key:  "remote-\(R.slug)-sources-table"
							refs: [RefUri]
							table: {
								columns: ["Artifact", "Location"]
								rows: [
									["Implementation", (components.#SrcLink & {#src: R.source}).out],
									["Unit / Integration tests", (components.#SrcLink & {#src: R.testSource}).out],
									["CUE schema", (components.#SrcLink & {#src: "polaris/components/lobster/remote.cue"}).out],
								]
							}
						},
						if len(ExampleLinks) > 0 {
							key:  "remote-\(R.slug)-examples"
							refs: [RefUri]
							md:   "### Topology examples using `\(R.tomlType)`\n\n" + strings.Join(ExampleLinks, "\n")
						},
					]
				}
			},
		]
	}
}
