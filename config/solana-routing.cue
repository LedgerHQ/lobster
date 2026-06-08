// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Route specific Solana methods to an archive node.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "solana-routing": lobster.#LobsterConfig & {
	remote: {
		backends: {
			regular: {type: "HttpEndpoint", name: "regular", uri: "http://localhost:8899"}
			archive: {type: "HttpEndpoint", name: "archive", uri: "http://archive:8899"}
			router: {type: "Switch", default: "regular", remotes: [
				{name: "getAccountInfo", remote: "archive"},
				{name: "getProgramAccounts", remote: "archive"},
				{name: "getConfirmedSignaturesForAddress2", remote: "archive"},
			]}
		}
		frontends: "/": {httpPath: "/", remote: "router"}
	}
}
