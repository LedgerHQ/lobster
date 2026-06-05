// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Route specific methods to an archive node, everything else to a regular node.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "method-routing": lobster.#LobsterConfig & {
	remote: {
		backends: {
			regular: {type: "Endpoint", name: "regular", uri: "http://regular-node:8545"}
			archive: {type: "Endpoint", name: "archive", uri: "http://archive-node:8545"}
			router: {type: "Switch", default: "regular", remotes: [
				{name: "eth_getLogs", remote: "archive"},
				{name: "eth_getBlockByNumber", remote: "archive"},
				{name: "debug_traceTransaction", remote: "archive"},
			]}
		}
		frontends: "/": {httpPath: "/", remote: "router"}
	}
}
