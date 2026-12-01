// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Guard a paid upstream with a token-bucket quota that refills once a day at midnight Paris time,
// mirroring the provider's own daily quota reset. Each JSON-RPC call debits one token; when the
// bucket cannot cover a request Lobster replies 429 (with Retry-After + X-RateLimit-* headers).
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "backpressure": lobster.#LobsterConfig & {
	host:      "0.0.0.0"
	port:      8082
	adminHost: "0.0.0.0"
	adminPort: 18082
	log:       "INFO"
	telemetry: "Yes"
	remote: {
		backends: {
			paid_node: {type: "HttpEndpoint", name: "paid_node", uri: "http://paid-node:8545"}
			guarded: {
				type:   "Backpressure"
				name:   "guarded"
				remote: "paid_node"
				strategy: {
					type:     "TokenBucket"
					capacity: 100000
					refresh:  {interval: "24h", time: "00:00:00", zone: "Europe/Paris"}
				}
			}
		}
		frontends: "/": {httpPath: "/", remote: "guarded"}
	}
}
