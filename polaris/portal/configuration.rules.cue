// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package portal

import "ledger.com/lobster/polaris/kb/config/checks"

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
