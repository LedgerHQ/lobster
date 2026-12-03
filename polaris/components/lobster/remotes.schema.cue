// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Schema for L1 remote facts extracted from compiled Scala RemoteDesc types and runtime tests.
// @why: Keeps the Polaris KB and portal 100% synchronized with RemoteDesc, toml.scala, and live Remote behavior.
// @ref: @/polaris/components/lobster/remotes.export.cue
// @ref: @/src/test/scala/lobster/polaris/LobsterKbExportSpec.scala
package lobster

import "strings"

#RemoteCategory:
	"leaf" |
		"routing" |
		"resilience" |
		"transform" |
		"performance" |
		"policy" |
		"observability" |
		"reference"

#HealthSemantics:
	"AlwaysEnabled" |
		"DelegatesToChild" |
		"AnyOfChildren" |
		"Configurable" |
		"ResolvedAtBuildTime"

#RemoteField: {
	name!:      string & !=""
	scalaType!: string & !=""
	required!:  bool
}

#RemoteFact: {
	tomlType!:        string & !=""
	slug!:            =~"^[a-z0-9][a-z0-9-]*$"
	scalaClass!:      string & !=""
	category!:        #RemoteCategory
	healthSemantics!: #HealthSemantics
	supportsWs!:      bool
	supportsBatch!:   bool
	fields!:          [...#RemoteField]
	source!:          string & !=""
	testSource!:      string & !=""
	exampleConfigs!:  [...string]
}

#RemotesCatalog: {
	remotes!: {[string]~(TomlType,_): #RemoteFact & {tomlType: TomlType}}
}

// @what: Populated by LobsterKbExportSpec into remotes.export.cue.
remotesCatalog: #RemotesCatalog

// @what: Hand-written operational guide for one remote, anchored to verified source/test paths.
#RemoteGuide: {
	summary!:     string & strings.MinRunes(20) & strings.MaxRunes(400)
	behavior!:    string & strings.MinRunes(30)
	whenToUse!:   string & strings.MinRunes(20)
	minimalToml!: string & !=""
	about!:       [...string] & [_, ...]
	reviewedAt!:  =~"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
	reviewedBy?:  string
}

remoteGuides: [string]: #RemoteGuide
