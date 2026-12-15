// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Route MEV methods to a load-balanced, method-rewriting pool with FallBack.
package config

import lobster "ledger.com/lobster/polaris/kb/config"

examples: "mev-protection": lobster.#LobsterConfig & {
	remote: {
		backends: {
			regular:            {type: "HttpEndpoint", name: "regular", uri: "http://localhost:8545"}
			mev_blink:          {type: "HttpEndpoint", name: "mev_blink", uri: "http://mev-blink:8545"}
			mev_merkle:         {type: "HttpEndpoint", name: "mev_merkle", uri: "http://mev-merkle:8545", path: "/v1/jsonrpc"}
			mev_blink_rewrite:  {type: "Rewrite", remote: "mev_blink", mapping: ledger_sendMevProtectedTransaction: "eth_sendRawTransaction"}
			mev_merkle_rewrite: {type: "Rewrite", remote: "mev_merkle", mapping: ledger_sendMevProtectedTransaction: "eth_sendRawTransaction"}
			mev_pool: {type: "LoadBalancer", strategy: {type: "WeightedRoundRobin"}, remotes: [
				{remote: "mev_blink_rewrite", weight: 1},
				{remote: "mev_merkle_rewrite", weight: 1},
			]}
			mev_with_fallback: {type: "FallBack", primary: "mev_pool", fallback: "regular"}
			router: {type: "Switch", default: "regular", remotes: [
				{name: "ledger_sendMevProtectedTransaction", remote: "mev_with_fallback"},
			]}
		}
		frontends: "/": {httpPath: "/", remote: "router"}
	}
}
