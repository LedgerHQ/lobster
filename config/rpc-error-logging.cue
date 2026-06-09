// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Emit structured WARN logs for selected JSON-RPC error responses.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "rpc-error-logging": lobster.#LobsterConfig & {
	remote: {
		backends: mainnet: {type: "HttpEndpoint", name: "mainnet", uri: "http://mainnet-node:8545"}
		frontends: "/eth": {
			httpPath: "/eth"
			remote:   "mainnet"
			logRpcError: method: "^eth_sendRawTransaction$|^eth_call$|^eth_estimateGas$"
		}
	}
}
