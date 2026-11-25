// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

// Streaming response types emitted by Remote.apply.

#IDContext: {
	value: #RequestID
	from:  int
	to:    int
}

#ResponseFrame:
	{type: "Header", chunk: bytes} |
		{type: "Body", chunk: bytes} |
		{type: "BodyEnd", chunk: bytes, id?: #IDContext} |
		{type: "Error", id: #RequestID, raw: bytes, lobsterErrorMessage?: string}
