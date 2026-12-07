// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Schema for L1 config descriptor, union, and enum facts extracted from compiled Scala types.
// @why: Keeps polaris/kb/config/*.cue synchronized with LobsterDesc, RemoteDesc, and toml.scala via config.rules.cue.
// @ref: @/polaris/kb/config/checks/schema.gen.cue
// @ref: @/polaris/kb/config/checks/config.rules.cue
// @ref: @/polaris/generator/ConfigSchemaExportSpec.scala
package checks

#ConfigFieldFact: {
	name!:      string & !=""
	scalaType!: string & !=""
	required!:  bool
}

#ConfigStructFact: {
	cueDef!:        string & =~"^#[A-Z][A-Za-z0-9]*$"
	scalaClass!:    string & !=""
	discriminator?: string & !=""
	fields!:        [...#ConfigFieldFact]
}

#ConfigSchemaCatalog: {
	structs!: {[string]~(CueDef,_): #ConfigStructFact & {cueDef: CueDef}}
	enums!:   {[string]: [...string] & [_, ...]}
	unions!:  {[string]: [...string] & [_, ...]}
}

// @what: Populated by ConfigSchemaExportSpec into schema.gen.cue.
configSchemaCatalog: #ConfigSchemaCatalog
