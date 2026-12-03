// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Schema for L1 server, error-code, metric, admin-endpoint, and example facts extracted from Scala.
// @ref: @/polaris/components/lobster/server.export.cue
// @ref: @/src/test/scala/lobster/polaris/LobsterKbExportSpec.scala
package lobster

#ServerDefaults: {
	host!:                 string & !=""
	port!:                 int & >0 & <=65535
	adminHost!:            string & !=""
	adminPort!:            int & >0 & <=65535
	log!:                  #LogLevel
	telemetry!:            #Telemetry
	parsing!:              #ParserMode
	cacheMaxBytes!:        int & >0
	maxIncomingBatchSize!: int & >0
}

#ErrorCodeFact: {
	name!:   string & !=""
	code!:   int
	origin!: "jsonrpc-2.0" | "lobster"
	source!: string & !=""
}

#MetricKind: "counter" | "gauge" | "observableGauge" | "histogram"

#MetricFact: {
	name!:        string & =~"^lobster_[a-z0-9_]+$"
	kind!:        #MetricKind
	unit!:        string & !=""
	description!: string & !=""
	source!:      string & !=""
}

#AdminEndpointFact: {
	method!:      "GET"
	path!:        string & !=""
	scope!:       "root" | "frontend"
	description!: string & !=""
	source!:      string & !=""
}

#ExampleConfigFact: {
	name!:    string & !=""
	cuePath!: string & !=""
	summary!: string & !=""
}

#UseCaseFact: {
	name!:    string & !=""
	title!:   string & !=""
	summary!: string & !=""
	cuePath!: string & !=""
	toml!:    string & !=""
	mermaid!: string & =~"^flowchart LR"
}

#ServerCatalog: {
	defaults!:       #ServerDefaults
	errorCodes!:     [...#ErrorCodeFact] & [_, ...]
	metrics!:        [...#MetricFact] & [_, ...]
	adminEndpoints!: [...#AdminEndpointFact] & [_, ...]
	examples!:       [...#ExampleConfigFact] & [_, ...]
	useCases!:       [...#UseCaseFact] & [_, ...]
}

// @what: Populated by LobsterKbExportSpec into server.export.cue.
serverCatalog: #ServerCatalog
