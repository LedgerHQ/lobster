// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Cogen invariants verified against L1 server, error, metric, and admin facts extracted by LobsterKbExportSpec.
// @ref: @/polaris/kb/server/server.gen.cue
// @ref: @/polaris/generator/LobsterKbExportSpec.scala
package server

import "list"

serverChecks: {
	[string]: true

	// @invariant: S1, LobsterDesc server defaults stay stable.
	"S1a: default host is 0.0.0.0":              serverCatalog.defaults.host == "0.0.0.0"
	"S1b: default port is 8082":                 serverCatalog.defaults.port == 8082
	"S1c: default adminPort is 18082":           serverCatalog.defaults.adminPort == 18082
	"S1d: default maxIncomingBatchSize is 1000": serverCatalog.defaults.maxIncomingBatchSize == 1000
	"S1f: default parser mode is Strict":        serverCatalog.defaults.parsing == "Strict"
	"S1g: default response buffer is 64 MiB":    serverCatalog.defaults.maxResponseBufferBytes == 67108864

	// @invariant: S2, standard JSON-RPC 2.0 and Lobster error codes are defined in JrpcErrors.
	let ErrorCodes = [for e in serverCatalog.errorCodes {e.code}]
	"S2a: ParseError (-32700) defined":         list.Contains(ErrorCodes, -32700)
	"S2b: InvalidRequest (-32600) defined":     list.Contains(ErrorCodes, -32600)
	"S2c: MethodNotFound (-32601) defined":     list.Contains(ErrorCodes, -32601)
	"S2d: InternalError (-32603) defined":      list.Contains(ErrorCodes, -32603)
	"S2e: RateLimitExhausted (-32005) defined": list.Contains(ErrorCodes, -32005)

	// @invariant: S3, all required admin endpoints are registered.
	let AdminPaths = [for a in serverCatalog.adminEndpoints {a.path}]
	"S3a: liveness probe registered":         list.Contains(AdminPaths, "/admin/probes/healthz")
	"S3b: readiness probe registered":        list.Contains(AdminPaths, "/admin/probes/health")
	"S3c: Mermaid flowchart endpoint exists": list.Contains(AdminPaths, "/<frontend>/admin/flowchart")

	// @invariant: S4, core OpenTelemetry metrics remain registered in Scala source.
	let MetricNames = [for m in serverCatalog.metrics {m.name}]
	for required in [
		"lobster_remote_health",
		"lobster_remote_batch_number",
		"lobster_remote_batch_duration",
		"lobster_remote_request_number",
		"lobster_incoming_request_number",
		"lobster_incoming_batch_rejected_number",
		"lobster_remote_response_bytes",
		"lobster_remote_cache_hit_number",
		"lobster_remote_cache_skipped_number",
		"lobster_store_operation_number",
		"lobster_store_operation_duration",
		"lobster_store_written_bytes",
		"lobster_store_memory_bytes",
		"lobster_store_postgresql_connections",
		"lobster_store_postgresql_waiters",
		"lobster_store_postgresql_pending_bytes",
		"lobster_store_postgresql_deleted_rows",
		"lobster_backpressure_rejected_number",
		"lobster_backpressure_tokens_available",
		"lobster_remote_http_ttfb",
		"lobster_remote_http_inflight",
		"lobster_ws_clients",
	] {
		"S4 \(required): OTel metric registered": list.Contains(MetricNames, required)
	}

	// @invariant: S5, typed CUE topology examples are present in config/.
	"S5: config/ holds at least 15 typed examples": len(serverCatalog.examples) >= 15

	// @invariant: S6, featured use cases carry real TOML and Mermaid flowcharts derived by Flowchart.apply.
	"S6a: at least 6 featured use cases exist": len(serverCatalog.useCases) >= 6
	for uc in serverCatalog.useCases {
		"S6 \(uc.name): use case has TOML and Mermaid diagram": uc.toml != "" & uc.mermaid =~ "^flowchart LR"
	}
}
