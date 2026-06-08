// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Simplest possible setup: a single endpoint behind "/".
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "simple": lobster.#LobsterConfig & {
	log:       "DEBUG"
	telemetry: "No"
	remote: {
		backends: main: {type: "HttpEndpoint", name: "simple", uri: "http://localhost:8545"}
		frontends: "/": {httpPath: "/", remote: "main"}
	}
}
