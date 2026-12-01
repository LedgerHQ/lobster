// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Regexp method routing — specific patterns must precede broader ones.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "regexp-routing": lobster.#LobsterConfig & {
	remote: {
		backends: {
			regular: {type: "HttpEndpoint", name: "regular", uri: "http://regular-node:8545"}
			archive: {type: "HttpEndpoint", name: "archive", uri: "http://archive-node:8545"}
			fast:    {type: "HttpEndpoint", name: "fast", uri: "http://fast-node:8545"}
			router: {type: "Switch", routing: "Regexp", default: "regular", remotes: [
				{name: "eth_call", remote: "fast"},
				{name: "eth_.*", remote: "archive"},
				{name: "debug_.*", remote: "archive"},
			]}
		}
		frontends: "/": {httpPath: "/", remote: "router"}
	}
}
