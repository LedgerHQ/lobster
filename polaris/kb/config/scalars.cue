// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package config

// The basic value types: host, port, log level, durations and the text choices.

#Host: string
#Port: int & >0 & <=65535

#WsUri:   =~"^wss?://"
#HttpUri: =~"^https?://"

// The `Authorization` header value: `<scheme> <credentials>`, for example `Bearer ${API_TOKEN}`.
#AuthToken: "" | =~"^[^ ]+ +[^ ]"

#LogLevel:         "TRACE" | "DEBUG" | "INFO" | "WARN" | "ERROR" | "FATAL"
#Telemetry:        "Yes" | "No" | "LoadTest"
#ParserMode:       "Strict" | "Lenient"
#Version:          "V1" | "V2"
#RoutingMode:      "Exact" | "Regexp"
#SwitchHealthMode: "AnyHealthy" | "AllHealthy" | "AlwaysEnabled"
#MethodFilterMode: "Allow" | "Deny"

#Duration:  string
#RpcMethod: string

#RequestID: int | string
