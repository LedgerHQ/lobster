// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Share block responses across instances and limit PostgreSQL operations per instance.
@experiment(try)

package config

import lobster "ledger.com/lobster/polaris/kb/config"

examples: "shared-cache": lobster.#LobsterConfig & {
	remote: {
		stores: db: {
			backpressure: {maxConcurrent: 8}
			strategy: {
				type:          "Postgresql"
				connectionUri: "postgresql://lobster@db.example.com:5432/lobster?sslmode=require"
				network:       "evm:1"
				// Create this table with key, value (BYTEA), and expires_at. See the README for the SQL.
				table:        "lobster_cache"
				maxConns:     8
				readTimeout:  "300ms"
				writeTimeout: "2s"
			}
		}
		backends: {
			node:   {type: "HttpEndpoint", uri: "http://node:8545"}
			blocks: {type: "Cache", store: "db", remote: "node", ttl: "1h"}
			router: {type: "Switch", default: "node", remotes: [{name: "eth_getBlockByHash", remote: "blocks"}]}
		}
		frontends: {
			"/": {httpPath: "/", remote: "router"}
		}
	}
}
