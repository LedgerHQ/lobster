// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Cache responses in memory, with one TTL per method pattern.
package config

import lobster "ledger.com/lobster/polaris/kb/config"

examples: "cached": lobster.#LobsterConfig & {
	host:      "0.0.0.0"
	port:      8082
	adminHost: "0.0.0.0"
	adminPort: 18082
	log:       "INFO"
	telemetry: "Yes"
	cache: {
		connectors: [{id: "mem", driver: "memory", memory: maxTotalSize: "1GB"}]
		policies: [
			{connector: "mem", methods: ["eth_blockNumber", "eth_gasPrice"], ttl: "1s"},
			{connector: "mem", methods: ["eth_getBlockByHash"], ttl: "1h"},
		]
	}
	remote: {
		backends: {
			node:        {type: "HttpEndpoint", name: "node", uri: "http://node:8545"}
			cached_node: {type: "Cache", name: "cached_node", remote: "node"}
		}
		frontends: "/": {httpPath: "/", remote: "cached_node"}
	}
}
