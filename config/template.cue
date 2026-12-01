// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Minimal single-backend template to copy and adapt.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "template": lobster.#LobsterConfig & {
	host:      "0.0.0.0"
	port:      8082
	log:       "INFO"
	telemetry: "Yes"
	remote: {
		backends: backend: {type: "HttpEndpoint", name: "backend", uri: "http://backend:8545"}
		frontends: "/":    {httpPath: "/", remote: "backend"}
	}
}
