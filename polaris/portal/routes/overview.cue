// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: /overview/ — Landing page with general JSON-RPC positioning and real use-case tabs (TOML + Mermaid).
package routes

import (
	pportal "ledger.com/polaris/portal"
	cfg "ledger.com/lobster/config"
	lobster "ledger.com/lobster/polaris/components/lobster"
	"ledger.com/lobster/polaris/kb/remotes"
	"ledger.com/lobster/polaris/kb/server"
)

#Overview: {
	let RemoteCount = len(remotes.remotesCatalog.remotes)
	let MetricCount = len(server.serverCatalog.metrics)
	let ExampleCount = len(server.serverCatalog.examples)
	let RuleCount = len(remotes.remoteChecks) + len(server.serverChecks)
	let DefaultPort = server.serverCatalog.defaults.port
	let AdminPort = server.serverCatalog.defaults.adminPort

	page: pportal.#DocPage & {
		slug:        "overview"
		title:       "Overview"
		description: "JSON-RPC proxy server in Scala 3."
		blocks: [
			{
				key: "ld-hero"
				refs: [
					"cue://ledger.com/lobster/polaris/kb/remotes/remotesCatalog",
				]
				md: """
					<section class="ld-hero-banner">
					<span class="ld-eyebrow">JSON-RPC proxy in Scala 3</span>
					<h1>Route, balance, and protect JSON-RPC services</h1>
					<p class="ld-hero-sub">Compose a proxy from \(RemoteCount) typed Remote nodes for any JSON-RPC 2.0 or 1.0 backend. Stream HTTP and WebSocket traffic without full payload buffering.</p>
					<div class="ld-hero-actions">
					<a class="ledger-cta ledger-cta--purple" href="/quickstart/">Start in 5 minutes &rarr;</a>
					<a class="ledger-cta ledger-cta--ghost" href="/remotes/">Browse \(RemoteCount) remotes &rarr;</a>
					</div>
					</section>
					"""
			},
			{
				key: "ld-problem"
				refs: [
					"cue://ledger.com/lobster/polaris/kb/server/serverCatalog",
				]
				md: """
					<section class="ld-problem-split">
					<div class="ld-problem-copy">
					<h2>One proxy tree in front of any JSON-RPC backend</h2>
					<p>Upstream RPC servers fail, hit rate limits, or expose different methods. Lobster sits between clients and backends on port <code>\(DefaultPort)</code>.</p>
					<p>You describe the routing tree in TOML. Lobster streams responses as <code>ResponseFrame</code> chunks and serves health probes on port <code>\(AdminPort)</code>.</p>
					</div>
					<div class="ld-problem-visual" aria-label="Request flow through Lobster">
					<p class="ld-problem-kicker">Streaming request pipeline</p>
					<svg viewBox="0 0 320 132" fill="none" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Clients to Lobster Remote tree to JSON-RPC backends">
					<rect x="20" y="6" width="280" height="30" fill="var(--surface)" stroke="var(--border-strong)"/>
					<text x="160" y="25" text-anchor="middle" fill="var(--fg1)" font-family="var(--font-mono)" font-size="10.5" font-weight="500">CLIENTS · HTTP &amp; WEBSOCKET</text>
					<line x1="160" y1="36" x2="160" y2="52" stroke="var(--lobster-accent)" stroke-width="1.5"/>
					<rect x="20" y="52" width="280" height="30" fill="var(--fg1)"/>
					<text x="160" y="71" text-anchor="middle" fill="var(--bg)" font-family="var(--font-mono)" font-size="10.5" font-weight="500">LOBSTER · REMOTE TREE</text>
					<line x1="160" y1="82" x2="160" y2="98" stroke="var(--lobster-accent)" stroke-width="1.5"/>
					<rect x="20" y="98" width="280" height="30" fill="var(--surface)" stroke="var(--border-strong)"/>
					<text x="160" y="117" text-anchor="middle" fill="var(--fg2)" font-family="var(--font-mono)" font-size="10.5" font-weight="500">JSON-RPC BACKENDS · HTTP &amp; WS</text>
					</svg>
					<p class="ld-problem-foot">Zero DOM parsing<span>\(MetricCount) OpenTelemetry metrics · \(ExampleCount) typed examples</span></p>
					</div>
					</section>
					"""
			},
			{
				key:  "ld-usecases-head"
				refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.useCases"]
				md: """
					<section class="ld-section ld-section--tight">
					<div class="ld-sec-head">
					<span class="ld-eyebrow">01 · Use cases &amp; real topologies</span>
					<h2>Real configurations, rendered from CUE</h2>
					<p>Select a use case below. Each diagram is computed directly in CUE from the real typed topology in <code>config/</code>.</p>
					</div>
					</section>
					"""
			},
			{
				key:  "ld-usecases-tabs"
				refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.useCases"]
				tabs: [for uc in server.serverCatalog.useCases {
					let Diagram = (lobster.#TopologyMermaid & {#topology: cfg.examples[uc.name].remote}).out
					title: uc.title
					blocks: [
						{
							key:  "uc-\(uc.name)-summary"
							refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.useCases"]
							md:   uc.summary
						},
						{
							key:  "uc-\(uc.name)-mermaid"
							refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.useCases"]
							md:   "```mermaid\n\(Diagram)\n```"
						},
						{
							key:  "uc-\(uc.name)-toml"
							refs: ["cue://ledger.com/lobster/polaris/kb/server/serverCatalog.useCases"]
							code: {
								lang:  "toml"
								title: "config/gen/\(uc.name).toml"
								text:  uc.toml
							}
						},
					]
				}]
			},
			{
				key: "ld-remotes-overview"
				refs: [
					"cue://ledger.com/lobster/polaris/kb/remotes/remotesCatalog",
					"cue://ledger.com/lobster/polaris/kb/remotes/remoteChecks",
					"cue://ledger.com/lobster/polaris/kb/server/serverChecks",
				]
				md: """
					<section class="ld-section">
					<div class="ld-sec-head">
					<span class="ld-eyebrow">02 · Composable remote algebra</span>
					<h2>\(RemoteCount) building blocks for any RPC topology</h2>
					<p>Nest remotes under <code>[remote.backends]</code> and mount them under <code>[remote.frontends]</code>. Every node shares the same streaming trait.</p>
					</div>
					<div class="ld-fed-wrap">
					<div class="ld-fed-head">
					<span>Remote families</span>
					<span>\(RemoteCount) types · \(RuleCount) checked invariants</span>
					</div>
					<table class="ld-fed-table">
					<thead><tr><th>Family</th><th>Remotes</th><th>Role</th></tr></thead>
					<tbody>
					<tr><td><span class="ld-tag ld-tag--purple">Leaf</span></td><td><a href="/remotes/http-endpoint/"><code>HttpEndpoint</code></a>, <a href="/remotes/ws-endpoint/"><code>WsEndpoint</code></a></td><td>Talk to HTTP or WebSocket upstream servers.</td></tr>
					<tr><td><span class="ld-tag">Routing</span></td><td><a href="/remotes/load-balancer/"><code>LoadBalancer</code></a>, <a href="/remotes/switch/"><code>Switch</code></a>, <a href="/remotes/query-param-switch/"><code>QueryParamSwitch</code></a></td><td>Balance traffic or route by method and query parameter.</td></tr>
					<tr><td><span class="ld-tag">Resilience</span></td><td><a href="/remotes/fallback/"><code>FallBack</code></a>, <a href="/remotes/jrpc-failover/"><code>JrpcFailover</code></a>, <a href="/remotes/backpressure/"><code>Backpressure</code></a></td><td>Handle unhealthy backends, JSON-RPC errors, and quotas.</td></tr>
					<tr><td><span class="ld-tag">Performance</span></td><td><a href="/remotes/cache/"><code>Cache</code></a>, <a href="/remotes/coalesce/"><code>Coalesce</code></a></td><td>Cache responses in Caffeine and merge identical in-flight calls.</td></tr>
					<tr><td><span class="ld-tag">Policy &amp; Ops</span></td><td><a href="/remotes/method-filter/"><code>MethodFilter</code></a>, <a href="/remotes/deny/"><code>Deny</code></a>, <a href="/remotes/rewrite/"><code>Rewrite</code></a>, <a href="/remotes/instrumented/"><code>Instrumented</code></a>, <a href="/remotes/ref/"><code>Ref</code></a></td><td>Filter methods, rewrite names, add metrics, and share instances.</td></tr>
					</tbody>
					</table>
					</div>
					<div class="ld-fed-split">
					<div class="ld-trace-box">
					<h3>Typical production stack</h3>
					<p>Put <code>Cache</code> outside <code>Backpressure</code> so cache hits do not spend upstream tokens.</p>
					<div class="ld-trace-chain">
					<span>Frontend &rarr; Switch &rarr; Cache &rarr; Coalesce</span>
					<span class="ld-trace-arrow">&darr; on miss</span>
					<span class="ld-trace-src">Backpressure &rarr; JrpcFailover &rarr; HttpEndpoint</span>
					</div>
					</div>
					<div class="ld-trace-box">
					<h3>Docs locked to Scala tests</h3>
					<p><code>LobsterKbExportSpec</code> extracts fields, defaults, errors, diagrams, and metrics directly from compiled Scala.</p>
					<div class="ld-trace-chain">
					<span>Scala types &amp; live tests &rarr; polaris/kb/*/*.gen.cue</span>
					<span class="ld-trace-arrow">&darr; verified by cue vet</span>
					<span class="ld-trace-src">\(RuleCount) invariants · <a href="/invariants/">View rules</a></span>
					</div>
					</div>
					</div>
					</section>
					"""
			},
			{
				key:  "ld-pillars"
				refs: []
				md: """
					<section class="ld-section">
					<div class="ld-sec-head">
					<span class="ld-eyebrow">03 · Workflow</span>
					<h2>From configuration to production</h2>
					<p>Write one typed topology, validate it before deploy, and monitor every method with OpenTelemetry.</p>
					</div>
					<div class="ld-flow-3">
					<div class="ld-flow-step">
					<span class="ld-flow-num">1 · Configure</span>
					<h3>Declare the tree</h3>
					<p>Write TOML directly or generate it from CUE schemas. Check all <a href="/remotes/">\(RemoteCount) remotes</a>.</p>
					</div>
					<div class="ld-flow-step">
					<span class="ld-flow-num">2 · Validate</span>
					<h3>Catch errors early</h3>
					<p>Run <code>mise run vet</code> and <code>sbt Test/compile</code> before startup to check schemas, regexes, and references.</p>
					</div>
					<div class="ld-flow-step">
					<span class="ld-flow-num">3 · Operate</span>
					<h3>Inspect live state</h3>
					<p>Read \(MetricCount) OTel metrics, health probes, and Mermaid flowcharts. See <a href="/configuration/">Configuration</a>.</p>
					</div>
					</div>
					<div class="ld-closing">
					<div>
					<h2>Run Lobster locally</h2>
					<p>Build the JAR, validate a sample topology, and send your first JSON-RPC request.</p>
					</div>
					<a class="ledger-cta ledger-cta--purple" href="/quickstart/">Open Quickstart &rarr;</a>
					</div>
					</section>
					"""
			},
		]
	}
}
