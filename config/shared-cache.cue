// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Share cached responses between Lobster instances: read from memory, then from Postgres, then from the node.
package config

import lobster "ledger.com/lobster/polaris/kb/config"

examples: "shared-cache": lobster.#LobsterConfig & {
	remote: {
		stores: db: {type: "Postgresql", connectionUri: "postgresql://lobster@db.example.com:5432/lobster", network: "evm:1"}
		backends: {
			node:   {type: "HttpEndpoint", name: "node", uri: "http://node:8545"}
			shared: {type: "Cache", name: "blocks-shared", store: "db", remote: "node", ttl: "1h"}
			local:  {type: "Cache", name: "blocks-local", remote: "shared", ttl: "5s"}
			router: {type: "Switch", default: "node", remotes: [{name: "eth_getBlockByHash", remote: "local"}]}
		}
		frontends: "/": {httpPath: "/", remote: "router"}
	}
}
