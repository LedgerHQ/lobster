// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Lobster Polaris documentation portal entry point.
// @ref: @/polaris/portal/routes/
// @ref: @/polaris/portal/components/
// @ref: @/polaris/portal/content/
// @ref: @/polaris.yaml
package portal

import (
	pportal "ledger.com/polaris/portal"
	"ledger.com/lobster/polaris/portal/routes"
)

site: pportal.#Portal & {
	title:     "Lobster"
	assets:    "assets"
	logo:      "favicon.svg"
	overrides: "theme"
	groups: [
		{
			title: "Start"
			pages: [
				routes.#Overview.page,
				routes.#Quickstart.page,
				routes.#Onboarding.page,
			]
		},
		{
			title: "Remotes"
			pages: [
				routes.#Remotes.page,
			]
		},
		{
			title: "Developer"
			pages: [
				routes.#Developer.page,
				routes.#Configuration.page,
				routes.#Invariants.page,
			]
		},
	]
}
