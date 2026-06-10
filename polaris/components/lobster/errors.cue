// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

#JrpcError: {
	code:    string
	message: string
	data?:   {...}
	...
}

#Errors: {
	[JrpcCode=string]: #JrpcError & {code: JrpcCode, _name: string}

	"-32700": {_name: "Parse Error",     message: "Parse error"}
	"-32600": {_name: "Invalid Request", message: string}
	"-32603": {_name: "Internal Error",  message: string}
	"-32005": {
		_name:   "Rate Limit Exhausted"
		message: "Lobster rate limit exhausted"
		data: {
			limit:      int & >0
			resetAt:    int
			retryAfter: int & >=0
		}
	}
}
