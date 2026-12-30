// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Share block responses across instances. Restrict /replay to trusted clients: it accepts store.put.
@experiment(try)

package config

import lobster "ledger.com/lobster/polaris/kb/config"

examples: "shared-cache": lobster.#LobsterConfig & {
	remote: {
		backends: {
			node: {type: "HttpEndpoint", uri: "http://node:8545"}
			db: {
				type: "Store"
				strategy: {
					type:          "Postgresql"
					connectionUri: "postgresql://lobster@db.example.com:5432/lobster?sslmode=require"
					network:       "evm:1"
					table:         "lobster_cache"
					maxConns:      8
					readTimeout:   "300ms"
					writeTimeout:  "2s"
				}
			}
			blocks: {type: "Cache", store: "db", remote: "node", ttl: "1h"}
			router: {type: "Switch", default: "node", remotes: [{name: "eth_getBlockByHash", remote: "blocks"}]}
		}
		frontends: {
			"/":       {httpPath: "/", remote: "router"}
			"/replay": {httpPath: "/replay", remote: "db"}
		}
	}
}
