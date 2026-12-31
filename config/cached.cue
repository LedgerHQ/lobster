// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Cache successful responses in memory, with a TTL and a byte budget.
package config

import lobster "ledger.com/lobster/polaris/kb/config"

examples: "cached": lobster.#LobsterConfig & {
	host:      "0.0.0.0"
	port:      8082
	adminHost: "0.0.0.0"
	adminPort: 18082
	log:       "INFO"
	telemetry: "Yes"
	remote: {
		stores: memory: {
			strategy:     {type: "Memory", maxBytes: 1073741824}
			backpressure: {type: "TokenBucket", capacity: 10000, refresh: interval: "1s"}
		}
		backends: {
			node:        {type: "HttpEndpoint", name: "node", uri: "http://node:8545"}
			cached_node: {type: "Cache", name: "cached_node", store: "memory", remote: "node", ttl: "60s"}
		}
		frontends: "/": {httpPath: "/", remote: "cached_node"}
	}
}
