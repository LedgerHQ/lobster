// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

// Request types flowing through the Remote algebra.

#RequestBody: {
	shape:  #Shape
	values: [#WireRequest, ...#WireRequest]
}

#HttpRequest: {
	uri:         string
	body:        #RequestBody
	queryParams: {[string]: string}
}

#HttpResponse: {
	status: int & >=100 & <=599
	body:   [...#ResponseFrame]
}

#RouteResult:
	{type: "NotFound"} |
		{type: "Found", response: #HttpResponse}
