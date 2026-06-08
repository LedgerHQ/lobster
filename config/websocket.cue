// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Route subscription methods to a WebSocket upstream, everything else to HTTP.
// The frontend serves both an HTTP path and a WebSocket path; subscriptions sent
// over the WS connection are switched to the wss:// endpoint, regular queries to
// the https:// endpoint.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "websocket": lobster.#LobsterConfig & {
	remote: {
		backends: {
			"eth-http": {type: "HttpEndpoint", name: "eth-http", uri: "https://eth-mainnet.example.com/rpc"}
			"eth-ws": {type: "WsEndpoint", name: "eth-ws", uri: "wss://eth-mainnet.example.com/rpc", batchCompatible: false}
			router: {type: "Switch", default: "eth-http", remotes: [
				{name: "eth_subscribe", remote: "eth-ws"},
				{name: "eth_unsubscribe", remote: "eth-ws"},
			]}
		}
		frontends: "/": {httpPath: "/", wsPath: "/ws", remote: "router"}
	}
}
