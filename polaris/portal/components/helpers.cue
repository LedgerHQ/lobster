// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Shared portal helpers for Lobster: GitHub links, reviewed prose rendering, and badge tones.
@experiment(try)

package components

import (
	"strings"
	pportal "ledger.com/polaris/portal"
)

#Repo: pportal.#Repo & {
	#url: "https://github.com/LedgerHQ/lobster"
}

// Formats a repo path ("src/main/scala/..." or "file.scala:42") as an inline Markdown link.
#SrcLink: {
	#src: string
	let Parts = strings.Split(#src, ":")
	let File = Parts[0]
	let Anchor = [if len(Parts) > 1 {"#L\(Parts[1])"}, ""][0]
	out: "[`\(#src)`](\(#Repo.blob)\(File)\(Anchor))"
}

#Written: pportal.#Written & {
	#names: {}
}

#CategoryOrder: [
	"leaf",
	"routing",
	"resilience",
	"performance",
	"transform",
	"policy",
	"observability",
	"reference",
]

#CategoryTone: {
	leaf:          "info"
	routing:       "accepted"
	resilience:    "high"
	performance:   "medium"
	transform:     "low"
	policy:        "critical"
	observability: "resolved"
	reference:     "muted"
}

#HealthTone: {
	AlwaysEnabled:       "accepted"
	DelegatesToChild:    "info"
	AnyOfChildren:       "medium"
	Configurable:        "high"
	BuiltIn:             "high"
	ResolvedAtBuildTime: "muted"
}

#MetricKindTone: {
	counter:         "accepted"
	upDownCounter:   "accepted"
	gauge:           "info"
	observableGauge: "medium"
	histogram:       "high"
}
