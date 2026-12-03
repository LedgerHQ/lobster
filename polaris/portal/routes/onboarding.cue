// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: /onboarding/ page rendering the Lobster onboarding guide from Typst sources.
// @ref: @/docs/onboarding/
package routes

import (
	pportal "ledger.com/polaris/portal"
	"ledger.com/lobster/polaris/portal/components"
)

#Onboarding: page: pportal.#DocPage & {
	slug:        "onboarding"
	title:       "Onboarding"
	description: "Lobster context, architecture, codebase, ecosystem, and research tracks."
	footer:      "Compiled from \((components.#SrcLink & {#src: "docs/onboarding/main.typ"}).out)."
	blocks: [
		{
			key:  "onboarding-typst"
			refs: []
			typst: {
				dir:   "docs/onboarding"
				main:  "main.typ"
				title: "Lobster Onboarding"
				pdf:   true
			}
		},
	]
}
