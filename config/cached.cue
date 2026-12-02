// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Cache successful responses with a TTL and an explicit global byte budget.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "cached": lobster.#LobsterConfig & {
	host:      "0.0.0.0"
	port:      8082
	adminHost: "0.0.0.0"
	adminPort: 18082
	log:       "INFO"
	telemetry: "Yes"
	cache: maxBytes: 1073741824
	remote: {
		backends: {
			node:        {type: "HttpEndpoint", name: "node", uri: "http://node:8545"}
			cached_node: {type: "Cache", name: "cached_node", remote: "node", ttl: "60s"}
		}
		frontends: "/": {httpPath: "/", remote: "cached_node"}
	}
}
