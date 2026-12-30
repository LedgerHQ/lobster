// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package portal

import (
	"strings"
	"ledger.com/lobster/polaris/kb/config/checks"
	"ledger.com/lobster/polaris/kb/remotes"
)

// Check the published rows, including their owning definition. A field on one
// variant must not satisfy a missing field of the same name on another.
_publishedFields: {
	for g in portal.groups
	for p in g.pages if p.title == "Configuration"
	for b in p.blocks if b.key == "cfg-fields-group"
	for t in b.group.blocks if t.key == "cfg-fields-table"
	for row in t.table.rows {
		(row[0]): (row[1]): true
	}
}

configPortalChecks: {
	[string]: true
	for _, tags in checks.configSchemaCatalog.unions
	for tag in tags {
		"#\(tag).type": _publishedFields["#\(tag)"]["type"]
	}
	for def, s in checks.configSchemaCatalog.structs
	for f in s.fields {
		"\(def).\(f.name)": _publishedFields[def][f.name]
	}
}

// Check the rendered cells on the owning page, independently of the global table.
_remoteFields: {
	for g in portal.groups
	for p in g.pages if p.title == "Remotes"
	for page in p.pages
	for b in page.blocks if strings.HasSuffix(b.key, "-config")
	for t in b.group.blocks if strings.HasSuffix(t.key, "-fields-table")
	for row in t.table.rows {
		(page.title): (t.key): (row.cells[0]): row.cells[1]
	}
}

remotePortalChecks: {
	[string]: true
	let Catalog = checks.configSchemaCatalog

	// Start from the config schema so a missing strategy page also fails vet.
	for name in Catalog.unions.Remote
	let Fields = Catalog.structs["#\(name)"].fields
	for strategy in Fields if strategy.name == "strategy" {
		let Slug = remotes.remotesCatalog.remotes[name].slug
		let Page = _remoteFields[strings.ToTitle(strings.Replace(Slug, "-", " ", -1))]
		for f in Fields {
			"\(name).\(f.name)": Page["remote-\(Slug)-fields-table"]["`\(f.name)`"] == "`\(f.scalaType)`"
		}
		for tag in Catalog.unions[strings.TrimSuffix(strategy.scalaType, "Desc")] {
			let Table = Page["remote-\(Slug)-\(strings.ToLower(tag))-fields-table"]
			"\(name).\(tag).type": Table["`strategy.type`"] == "`\"\(tag)\"`"
			for field in Catalog.structs["#\(tag)"].fields {
				"\(name).\(tag).\(field.name)": Table["`strategy.\(field.name)`"] == "`\(field.scalaType)`"
			}
		}
	}
}
