// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Filter methods by regex, for HTTP and WebSocket clients alike. The public frontend
// hides the debug and admin namespaces of the node; the WebSocket-only frontend exposes
// only the subscriptions and a few reads. A method that does not go through gets
// -32601 Method not found.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "method-filter": lobster.#LobsterConfig & {
	remote: {
		backends: {
			"eth-http":    {type: "HttpEndpoint", name: "eth-http", uri: "https://eth-mainnet.example.com/rpc"}
			"eth-ws":      {type: "WsEndpoint", name: "eth-ws", uri: "wss://eth-mainnet.example.com/rpc"}
			public:        {type: "MethodFilter", mode: "Deny", methods: ["debug_.*", "admin_.*", "personal_.*"], remote: "eth-http"}
			subscriptions: {type: "MethodFilter", mode: "Allow", methods: ["eth_(un)?subscribe", "eth_chainId"], remote: "eth-ws"}
		}
		frontends: {
			http: {httpPath: "/", remote: "public"}
			ws:   {wsPath: "/ws", remote: "subscriptions"}
		}
	}
}
