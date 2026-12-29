// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Bitcoin nodes load-balanced, with HTTP Basic auth tokens.
package config

import lobster "ledger.com/lobster/polaris/kb/config"

examples: "bitcoin-nodes": lobster.#LobsterConfig & {
	remote: {
		backends: {
			node1: {type: "HttpEndpoint", name: "node1", uri: "http://node1:8332", authToken: "Basic dXNlcjpwYXNzd29yZA=="}
			node2: {type: "HttpEndpoint", name: "node2", uri: "http://node2:8332", authToken: "Basic dXNlcjpwYXNzd29yZA=="}
			node3: {type: "HttpEndpoint", name: "node3", uri: "http://node3:8332", authToken: "Basic dXNlcjpwYXNzd29yZA=="}
			lb: {type: "LoadBalancer", strategy: {type: "WeightedRoundRobin"}, remotes: [
				{remote: "node1", weight: 1},
				{remote: "node2", weight: 1},
				{remote: "node3", weight: 1},
			]}
		}
		frontends: "/": {httpPath: "/", remote: "lb"}
	}
}
