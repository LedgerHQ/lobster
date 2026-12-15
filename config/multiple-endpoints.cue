// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Several chains, each on its own frontend path, plus a multi-chain LB.
package config

import lobster "ledger.com/lobster/polaris/kb/config"

examples: "multiple-endpoints": lobster.#LobsterConfig & {
	remote: {
		backends: {
			ethereum_node: {type: "HttpEndpoint", name: "ethereum", uri: "http://eth-node:8545"}
			polygon_node:  {type: "HttpEndpoint", name: "polygon", uri: "http://polygon-node:8545"}
			bsc_node:      {type: "HttpEndpoint", name: "bsc", uri: "http://bsc-node:8545"}
			multi_chain_lb: {type: "LoadBalancer", strategy: {type: "WeightedRoundRobin"}, remotes: [
				{remote: "ethereum_node", weight: 2},
				{remote: "polygon_node", weight: 1},
				{remote: "bsc_node", weight: 1},
			]}
		}
		frontends: {
			eth_frontend:     {httpPath: "/eth", remote: "ethereum_node"}
			polygon_frontend: {httpPath: "/polygon", remote: "polygon_node"}
			multi_frontend:   {httpPath: "/multi", remote: "multi_chain_lb"}
		}
	}
}
