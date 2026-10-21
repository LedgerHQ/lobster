// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Route subscription methods to a WebSocket upstream, everything else to HTTP.
// The frontend serves both an HTTP path and a WebSocket path. Each WebSocket client
// gets its own upstream connection to the wss:// endpoint, so eth_unsubscribe reaches
// the connection that holds the subscription. Regular queries go to the https:// endpoint.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "websocket": lobster.#LobsterConfig & {
	remote: {
		backends: {
			"eth-http": {type: "HttpEndpoint", name: "eth-http", uri: "https://eth-mainnet.example.com/rpc"}
			"eth-ws": {type: "WsEndpoint", name: "eth-ws", uri: "wss://eth-mainnet.example.com/rpc"}
			router: {type: "Switch", default: "eth-http", remotes: [
				{name: "eth_subscribe", remote: "eth-ws"},
				{name: "eth_unsubscribe", remote: "eth-ws"},
			]}
		}
		frontends: "/": {httpPath: "/", wsPath: "/ws", remote: "router"}
	}
	ws: {maxClients: 5000, pingInterval: "20s"}
}
