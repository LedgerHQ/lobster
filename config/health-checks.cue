// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Periodic JSON-RPC health probe on the primary, FallBack to a secondary.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "health-checks": lobster.#LobsterConfig & {
	host:      "0.0.0.0"
	port:      8082
	log:       "DEBUG"
	telemetry: "Yes"
	remote: {
		backends: {
			primary: {
				type: "HttpEndpoint"
				name: "primary"
				uri:  "http://primary:8545"
				healthDesc: {
					type:   "Periodic"
					period: "30s"
					action: {type: "CheckJrpc", request: {id: 1, method: "eth_chainId"}}
				}
			}
			secondary: {type: "HttpEndpoint", name: "secondary", uri: "http://secondary:8545", healthDesc: type: "AlwaysEnabled"}
			main:      {type: "FallBack", primary: "primary", fallback: "secondary"}
		}
		frontends: "/": {httpPath: "/", remote: "main"}
	}
}
