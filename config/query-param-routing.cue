// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// Route by the ?mevProvider query parameter.
package config

import lobster "ledger.com/lobster/polaris/components/lobster"

examples: "query-param-routing": lobster.#LobsterConfig & {
	remote: {
		backends: {
			regular:    {type: "HttpEndpoint", name: "regular", uri: "http://localhost:8545"}
			mev_blink:  {type: "HttpEndpoint", name: "mev_blink", uri: "http://mev-blink:8545"}
			mev_merkle: {type: "HttpEndpoint", name: "mev_merkle", uri: "http://mev-merkle:8545"}
			router: {type: "QueryParamSwitch", key: "mevProvider", default: "regular", remotes: [
				{value: "blink", remote: "mev_blink"},
				{value: "merkle", remote: "mev_merkle"},
			]}
		}
		frontends: "/": {httpPath: "/", remote: "router"}
	}
}
