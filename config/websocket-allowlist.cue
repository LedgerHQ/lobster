// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Allow only subscriptions on WebSocket. The WebSocket frontend has its own Switch, whose
// default is Deny: any other method gets -32601 Method not found. The HTTP frontend keeps
// every method.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "websocket-allowlist": lobster.#LobsterConfig & {
	remote: {
		backends: {
			"eth-http": {type: "HttpEndpoint", name: "eth-http", uri: "https://eth-mainnet.example.com/rpc"}
			"eth-ws":   {type: "WsEndpoint", name: "eth-ws", uri: "wss://eth-mainnet.example.com/rpc"}
			deny:       {type: "Deny"}
			subscriptions: {type: "Switch", default: "deny", remotes: [
				{name: "eth_subscribe", remote: "eth-ws"},
				{name: "eth_unsubscribe", remote: "eth-ws"},
			]}
		}
		frontends: {
			http: {httpPath: "/", remote: "eth-http"}
			ws:   {wsPath: "/ws", remote: "subscriptions"}
		}
	}
}
