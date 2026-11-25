// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// MEV protection across four query-param-selected, method-rewriting providers.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "mev-query-param": lobster.#LobsterConfig & {
	remote: {
		backends: {
			regular:       {type: "HttpEndpoint", name: "regular", uri: "http://localhost:8545"}
			blink_raw:     {type: "HttpEndpoint", name: "blink", uri: "http://mev-blink:8545"}
			merkle_raw:    {type: "HttpEndpoint", name: "merkle", uri: "http://mev-merkle:8545", path: "/v1/jsonrpc"}
			flashbots_raw: {type: "HttpEndpoint", name: "flashbots", uri: "http://mev-flashbots:8545"}
			eden_raw:      {type: "HttpEndpoint", name: "eden", uri: "http://mev-eden:8545"}
			blink:         {type: "Rewrite", remote: "blink_raw", mapping: ledger_sendMevProtectedTransaction: "eth_sendRawTransaction"}
			merkle:        {type: "Rewrite", remote: "merkle_raw", mapping: ledger_sendMevProtectedTransaction: "eth_sendRawTransaction"}
			flashbots:     {type: "Rewrite", remote: "flashbots_raw", mapping: ledger_sendMevProtectedTransaction: "eth_sendRawTransaction"}
			eden:          {type: "Rewrite", remote: "eden_raw", mapping: ledger_sendMevProtectedTransaction: "eth_sendRawTransaction"}
			router: {type: "QueryParamSwitch", key: "mevProvider", default: "regular", remotes: [
				{value: "blink", remote: "blink"},
				{value: "merkle", remote: "merkle"},
				{value: "flashbots", remote: "flashbots"},
				{value: "eden", remote: "eden"},
			]}
		}
		frontends: "/": {httpPath: "/", remote: "router"}
	}
}
