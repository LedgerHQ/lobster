// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: /remotes/<slug>/ — Detailed documentation page for a single Lobster remote.
package routes

import (
	"strings"
	pportal "ledger.com/polaris/portal"
	"ledger.com/lobster/polaris/kb/config/checks"
	"ledger.com/lobster/polaris/kb/remotes"
	"ledger.com/lobster/polaris/portal/components"
)

#RemotePage: {
	#name!: string
	let R = remotes.remotesCatalog.remotes[#name]
	let G = remotes.remoteGuides[#name]

	let RefUri = "cue://ledger.com/lobster/polaris/kb/remotes/remotesCatalog.remotes.\(#name)"
	let GuideUri = "cue://ledger.com/lobster/polaris/kb/remotes/remoteGuides.\(#name)"
	let FieldsUri = "cue://ledger.com/lobster/polaris/kb/config/checks/configSchemaCatalog.structs"

	// Use the TOML layout: LoadBalancer.remotes belongs to the parent. Ref is a bare string.
	let Catalog = checks.configSchemaCatalog
	let Fields = [if R.category != "reference" {Catalog.structs["#\(#name)"].fields}, R.fields][0]
	let Tables = [
		{
			key:    "remote-\(R.slug)-fields-table"
			fields: Fields
		},
		for f in Fields if f.name == "strategy"
		for tag in Catalog.unions[strings.TrimSuffix(f.scalaType, "Desc")] {
			key: "remote-\(R.slug)-\(strings.ToLower(tag))-fields-table"
			fields: [
				{name: "strategy.type", scalaType: "\"\(tag)\"", required: true},
				for field in Catalog.structs["#\(tag)"].fields {
					name:      "strategy.\(field.name)"
					scalaType: field.scalaType
					required:  field.required
				},
			]
		},
	]

	let WsBadge = [if R.supportsWs {"Yes"}, "HTTP only"][0]
	let BatchBadge = [if R.supportsBatch {"Yes"}, "Single only"][0]

	let ExampleLinks = [for p in R.exampleConfigs {"- \((components.#SrcLink & {#src: p}).out)"}]

	page: pportal.#DocPage & {
		// The page URL is the slug of its title: "http-endpoint" gives "Http Endpoint".
		title:       strings.ToTitle(strings.Replace(R.slug, "-", " ", -1))
		description: G.summary
		footer:      "Guide reviewed \(G.reviewedAt). Sources: \(strings.Join([for p in G.about {"`\(p)`"}], ", ")). Fields and health semantics come from `ConfigSchemaExportSpec` and `LobsterKbExportSpec`."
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
						for t in Tables if len(t.fields) > 0 {
							key:  t.key
							refs: [RefUri, FieldsUri]
							table: {
								columns: ["Field", "Scala type or fixed value", "Required"]
								rows: [for f in t.fields {
									let ReqBadge = [if f.required {{badge: "required", tone: "high"}}, {badge: "optional", tone: "muted"}][0]
									cells: [
										"`\(f.name)`",
										"`\(f.scalaType)`",
										ReqBadge,
									]
								}]
							}
						},
						if len(Fields) == 0 {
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
					title: "Schema & examples"
					blocks: [
						{
							key:  "remote-\(R.slug)-sources-table"
							refs: [RefUri]
							table: {
								columns: ["Artifact", "Location"]
								rows: [
									["CUE schema", (components.#SrcLink & {#src: "polaris/kb/config/remote.cue"}).out],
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
