// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @generated: L1 server, error, metric, admin-endpoint, and example facts extracted from Scala.
// @ref: @/src/test/scala/lobster/polaris/LobsterKbExportSpec.scala
// @ref: $> mise run gen:lobster-kb
package lobster

serverCatalog: {
	defaults: {
		host:                 "0.0.0.0"
		port:                 8082
		adminHost:            "0.0.0.0"
		adminPort:            18082
		log:                  "INFO"
		telemetry:            "Yes"
		parsing:              "Strict"
		cacheMaxBytes:        67108864
		maxIncomingBatchSize: 100
	}
	errorCodes: [
		{name: "ParseError", code: -32700, origin: "jsonrpc-2.0", source: "src/main/scala/lobster/JrpcErrors.scala"},
		{name: "InvalidRequest", code: -32600, origin: "jsonrpc-2.0", source: "src/main/scala/lobster/JrpcErrors.scala"},
		{name: "MethodNotFound", code: -32601, origin: "jsonrpc-2.0", source: "src/main/scala/lobster/JrpcErrors.scala"},
		{name: "InternalError", code: -32603, origin: "jsonrpc-2.0", source: "src/main/scala/lobster/JrpcErrors.scala"},
		{name: "RateLimitExhausted", code: -32005, origin: "lobster", source: "src/main/scala/lobster/JrpcErrors.scala"},
	]
	metrics: [
		{name: "lobster_backpressure_rejected_number", kind: "counter", unit: "{request}", description: "Number of JSON-RPC calls rejected by backpressure", source: "src/main/scala/lobster/remotes/Backpressure.scala:60"},
		{name: "lobster_backpressure_tokens_available", kind: "observableGauge", unit: "{token}", description: "Tokens currently available in the backpressure bucket", source: "src/main/scala/lobster/remotes/TokenBucket.scala:86"},
		{name: "lobster_cache_eviction_weight", kind: "observableGauge", unit: "B", description: "Cumulative evicted weight in bytes since process start", source: "src/main/scala/lobster/cache/ResponseCache.scala:138"},
		{name: "lobster_cache_evictions", kind: "observableGauge", unit: "{entry}", description: "Cumulative evicted entries since process start", source: "src/main/scala/lobster/cache/ResponseCache.scala:130"},
		{name: "lobster_incoming_batch_rejected_number", kind: "counter", unit: "{request}", description: "Number of JSON-RPC calls in incoming batches rejected for exceeding the maximum batch size", source: "src/main/scala/lobster/LobsterServer.scala:47"},
		{name: "lobster_incoming_request_number", kind: "counter", unit: "{request}", description: "Number of HTTP requests received by the server before routing", source: "src/main/scala/lobster/Instruments.scala:85"},
		{name: "lobster_remote_batch_duration", kind: "histogram", unit: "ms", description: "Histogram of network round trips", source: "src/main/scala/lobster/Instruments.scala:73"},
		{name: "lobster_remote_batch_number", kind: "counter", unit: "{batch}", description: "Number of network round trips (batches made by the http remote)", source: "src/main/scala/lobster/Instruments.scala:67"},
		{name: "lobster_remote_cache_hit_number", kind: "counter", unit: "{request}", description: "Number of JSON-RPC calls looked up in the response cache, split by hit and miss", source: "src/main/scala/lobster/Instruments.scala:97"},
		{name: "lobster_remote_coalesce_joined_number", kind: "counter", unit: "{request}", description: "Number of JSON-RPC requests deduplicated by joining an identical in-flight upstream call", source: "src/main/scala/lobster/remotes/Coalesce.scala:32"},
		{name: "lobster_remote_health", kind: "gauge", unit: "{health}", description: "Health of the remote service", source: "src/main/scala/lobster/Instruments.scala:61"},
		{name: "lobster_remote_http_inflight", kind: "observableGauge", unit: "{connection}", description: "client.run connections checked out (acquired but not released) per remote. A floor ratcheting up at low traffic = leaked connections/permits.", source: "src/main/scala/lobster/LobsterClient.scala:77"},
		{name: "lobster_remote_http_pool_connections", kind: "observableGauge", unit: "{connection}", description: "Total number of connections currently held in the ember pool per remote", source: "src/main/scala/lobster/LobsterClient.scala:70"},
		{name: "lobster_remote_http_ttfb", kind: "histogram", unit: "ms", description: "Time from request dispatch to HTTP response headers received (includes pool wait, TCP, server processing)", source: "src/main/scala/lobster/remotes/HttpRemote.scala:198"},
		{name: "lobster_remote_request_number", kind: "counter", unit: "{request}", description: "Number of requests made by the http remote across all batches", source: "src/main/scala/lobster/Instruments.scala:79"},
		{name: "lobster_remote_response_bytes_total", kind: "counter", unit: "By", description: "Total size in bytes of the JSON-RPC response objects", source: "src/main/scala/lobster/Instruments.scala:91"},
		{name: "lobster_ws_clients", kind: "observableGauge", unit: "{client}", description: "Number of connected WebSocket clients", source: "src/main/scala/lobster/WsClients.scala:92"},
		{name: "lobster_ws_connection_duration", kind: "histogram", unit: "s", description: "Duration of a WebSocket client connection, recorded when it closes", source: "src/main/scala/lobster/WsClients.scala:97"},
		{name: "lobster_ws_connection_notifications", kind: "histogram", unit: "{notification}", description: "Number of notifications sent to a WebSocket client, recorded when its connection closes", source: "src/main/scala/lobster/WsClients.scala:106"},
	]
	adminEndpoints: [
		{method: "GET", path: "/admin/probes/healthz", scope: "root", description: "Liveness probe; always returns HTTP 200 OK.", source: "src/main/scala/lobster/LobsterServer.scala"},
		{method: "GET", path: "/admin/probes/health", scope: "root", description: "Readiness probe across all frontends (any healthy -> 200, none healthy -> 503).", source: "src/main/scala/lobster/LobsterServer.scala"},
		{method: "GET", path: "/<frontend>/admin/probes/healthz", scope: "frontend", description: "Per-frontend liveness probe; always returns HTTP 200 OK.", source: "src/main/scala/lobster/LobsterServer.scala"},
		{method: "GET", path: "/<frontend>/admin/probes/health", scope: "frontend", description: "Per-frontend readiness probe evaluating that frontend's remote health check.", source: "src/main/scala/lobster/LobsterServer.scala"},
		{method: "GET", path: "/<frontend>/admin/flowchart", scope: "frontend", description: "Renders an HTML page with a Mermaid flowchart of that frontend's resolved remote topology.", source: "src/main/scala/lobster/LobsterServer.scala"},
	]
	examples: [
		{name: "backpressure", cuePath: "config/backpressure.cue", summary: "Guard a paid upstream with a token-bucket quota that refills once a day at midnight Paris time, mirroring the provider's own daily quota reset. Each JSON-RPC call debits one token; when the bucket cannot cover a request Lobster replies 429 (with Retry-After + X-RateLimit-* headers)."},
		{name: "bitcoin-nodes", cuePath: "config/bitcoin-nodes.cue", summary: "Bitcoin nodes load-balanced, with HTTP Basic auth tokens."},
		{name: "cached", cuePath: "config/cached.cue", summary: "Cache successful responses with a TTL and an explicit global byte budget."},
		{name: "health-checks", cuePath: "config/health-checks.cue", summary: "Periodic JSON-RPC health probe on the primary, FallBack to a secondary."},
		{name: "load-balancer", cuePath: "config/load-balancer.cue", summary: "Load balance across three equally-weighted Ethereum nodes."},
		{name: "method-filter", cuePath: "config/method-filter.cue", summary: "Filter methods by regex, for HTTP and WebSocket clients alike. The public frontend hides the debug and admin namespaces of the node; the WebSocket-only frontend exposes only the subscriptions and a few reads. A method that does not go through gets -32601 Method not found."},
		{name: "method-routing", cuePath: "config/method-routing.cue", summary: "Route specific methods to an archive node, everything else to a regular node."},
		{name: "mev-protection", cuePath: "config/mev-protection.cue", summary: "Route MEV methods to a load-balanced, method-rewriting pool with FallBack."},
		{name: "mev-query-param", cuePath: "config/mev-query-param.cue", summary: "MEV protection across four query-param-selected, method-rewriting providers."},
		{name: "multiple-endpoints", cuePath: "config/multiple-endpoints.cue", summary: "Several chains, each on its own frontend path, plus a multi-chain LB."},
		{name: "query-param-routing", cuePath: "config/query-param-routing.cue", summary: "Route by the ?mevProvider query parameter."},
		{name: "regexp-routing", cuePath: "config/regexp-routing.cue", summary: "Regexp method routing — specific patterns must precede broader ones."},
		{name: "rpc-error-logging", cuePath: "config/rpc-error-logging.cue", summary: "Emit structured WARN logs for selected JSON-RPC error responses."},
		{name: "simple", cuePath: "config/simple.cue", summary: "Simplest possible setup: a single endpoint behind \"/\"."},
		{name: "solana-routing", cuePath: "config/solana-routing.cue", summary: "Route specific Solana methods to an archive node."},
		{name: "template", cuePath: "config/template.cue", summary: "Minimal single-backend template to copy and adapt."},
		{name: "websocket-allowlist", cuePath: "config/websocket-allowlist.cue", summary: "Allow only subscriptions on WebSocket. The WebSocket frontend has its own Switch, whose default is Deny: any other method gets -32601 Method not found. The HTTP frontend keeps every method."},
		{name: "websocket", cuePath: "config/websocket.cue", summary: "Route subscription methods to a WebSocket upstream, everything else to HTTP. The frontend serves both an HTTP path and a WebSocket path. Each WebSocket client gets its own upstream connection to the wss:// endpoint, so eth_unsubscribe reaches the connection that holds the subscription. Regular queries go to the https:// endpoint."},
	]
	useCases: [
		{name: "load-balancer", title: "Load balancing", summary: "Spread JSON-RPC traffic across multiple backend services with weights.", cuePath: "config/load-balancer.cue", toml: "[remote]\n[remote.backends]\n[remote.backends.lb]\ntype = 'LoadBalancer'\n\n[[remote.backends.lb.remotes]]\nremote = 'node1'\nweight = 1\n\n[[remote.backends.lb.remotes]]\nremote = 'node2'\nweight = 1\n\n[[remote.backends.lb.remotes]]\nremote = 'node3'\nweight = 1\n\n[remote.backends.node1]\nname = 'node1'\ntype = 'HttpEndpoint'\nuri = 'http://node1:8545'\n\n[remote.backends.node2]\nname = 'node2'\ntype = 'HttpEndpoint'\nuri = 'http://node2:8545'\n\n[remote.backends.node3]\nname = 'node3'\ntype = 'HttpEndpoint'\nuri = 'http://node3:8545'\n\n[remote.frontends]\n[remote.frontends.'/']\nhttpPath = '/'\nremote = 'lb'", mermaid: "flowchart LR\nid1[Load Balancer ⚖️]\nid2[🌏 node1]\nid3[🌏 node2]\nid4[🌏 node3]\nid1 --33.33333333333333%--> id2\nid1 --33.33333333333333%--> id3\nid1 --33.33333333333333%--> id4"},
		{name: "method-routing", title: "Method routing", summary: "Route specific RPC methods to dedicated backends and keep a default pool.", cuePath: "config/method-routing.cue", toml: "[remote]\n[remote.backends]\n[remote.backends.archive]\nname = 'archive'\ntype = 'HttpEndpoint'\nuri = 'http://archive-node:8545'\n\n[remote.backends.regular]\nname = 'regular'\ntype = 'HttpEndpoint'\nuri = 'http://regular-node:8545'\n\n[remote.backends.router]\ndefault = 'regular'\ntype = 'Switch'\n\n[[remote.backends.router.remotes]]\nname = 'eth_getLogs'\nremote = 'archive'\n\n[[remote.backends.router.remotes]]\nname = 'eth_getBlockByNumber'\nremote = 'archive'\n\n[[remote.backends.router.remotes]]\nname = 'debug_traceTransaction'\nremote = 'archive'\n\n[remote.frontends]\n[remote.frontends.'/']\nhttpPath = '/'\nremote = 'router'", mermaid: "flowchart LR\nid1[Method Switch 🔀]\nid2[🌏 archive]\nid3[🌏 regular]\nid1 --eth_getLogs()--> id2\nid1 --eth_getBlockByNumber()--> id2\nid1 --debug_traceTransaction()--> id2\nid1 --Default()--> id3"},
		{name: "health-checks", title: "Health & fallback", summary: "Run periodic JSON-RPC probes on a primary backend and switch to a backup on error.", cuePath: "config/health-checks.cue", toml: "host = '0.0.0.0'\nlog = 'DEBUG'\nport = 8082\ntelemetry = 'Yes'\n\n[remote]\n[remote.backends]\n[remote.backends.main]\nfallback = 'secondary'\nprimary = 'primary'\ntype = 'FallBack'\n\n[remote.backends.primary]\nname = 'primary'\ntype = 'HttpEndpoint'\nuri = 'http://primary:8545'\n\n[remote.backends.primary.healthDesc]\nperiod = '30s'\ntype = 'Periodic'\n\n[remote.backends.primary.healthDesc.action]\ntype = 'CheckJrpc'\n\n[remote.backends.primary.healthDesc.action.request]\nid = 1\nmethod = 'eth_chainId'\n\n[remote.backends.secondary]\nname = 'secondary'\ntype = 'HttpEndpoint'\nuri = 'http://secondary:8545'\n\n[remote.backends.secondary.healthDesc]\ntype = 'AlwaysEnabled'\n\n[remote.frontends]\n[remote.frontends.'/']\nhttpPath = '/'\nremote = 'main'", mermaid: "flowchart LR\nid1[Fallback 🪂]\nid2[🌏 primary]\nid3[🌏 secondary]\nid1 --Primary ✅--> id2\nid1 --Fallback ⚠--> id3"},
		{name: "cached", title: "Response caching", summary: "Cache successful responses in memory with a TTL and a global byte budget.", cuePath: "config/cached.cue", toml: "adminHost = '0.0.0.0'\nadminPort = 18082\nhost = '0.0.0.0'\nlog = 'INFO'\nport = 8082\ntelemetry = 'Yes'\n\n[cache]\nmaxBytes = 1073741824\n\n[remote]\n[remote.backends]\n[remote.backends.cached_node]\nname = 'cached_node'\nremote = 'node'\nttl = '60s'\ntype = 'Cache'\n\n[remote.backends.node]\nname = 'node'\ntype = 'HttpEndpoint'\nuri = 'http://node:8545'\n\n[remote.frontends]\n[remote.frontends.'/']\nhttpPath = '/'\nremote = 'cached_node'", mermaid: "flowchart LR\nid1[🌏 node]\nid2[Cache 🗄️ (ttl=60 seconds)]\nid2 --caches--> id1"},
		{name: "backpressure", title: "Rate limiting", summary: "Protect an upstream quota with a phase-aligned token bucket that replies HTTP 429.", cuePath: "config/backpressure.cue", toml: "adminHost = '0.0.0.0'\nadminPort = 18082\nhost = '0.0.0.0'\nlog = 'INFO'\nport = 8082\ntelemetry = 'Yes'\n\n[remote]\n[remote.backends]\n[remote.backends.guarded]\nname = 'guarded'\nremote = 'paid_node'\ntype = 'Backpressure'\n\n[remote.backends.guarded.strategy]\ncapacity = 100000\ntype = 'TokenBucket'\n\n[remote.backends.guarded.strategy.refresh]\ninterval = '24h'\ntime = '00:00:00'\nzone = 'Europe/Paris'\n\n[remote.backends.paid_node]\nname = 'paid_node'\ntype = 'HttpEndpoint'\nuri = 'http://paid-node:8545'\n\n[remote.frontends]\n[remote.frontends.'/']\nhttpPath = '/'\nremote = 'guarded'", mermaid: "flowchart LR\nid1[🌏 paid_node]\nid2[Backpressure 🚦 (TokenBucket 100000 / 24 hours)]\nid2 --guards--> id1"},
		{name: "websocket", title: "HTTP + WebSocket", summary: "Serve HTTP and WebSocket clients on one frontend and route subscriptions to WebSocket.", cuePath: "config/websocket.cue", toml: "[remote]\n[remote.backends]\n[remote.backends.eth-http]\nname = 'eth-http'\ntype = 'HttpEndpoint'\nuri = 'https://eth-mainnet.example.com/rpc'\n\n[remote.backends.eth-ws]\nname = 'eth-ws'\ntype = 'WsEndpoint'\nuri = 'wss://eth-mainnet.example.com/rpc'\n\n[remote.backends.router]\ndefault = 'eth-http'\ntype = 'Switch'\n\n[[remote.backends.router.remotes]]\nname = 'eth_subscribe'\nremote = 'eth-ws'\n\n[[remote.backends.router.remotes]]\nname = 'eth_unsubscribe'\nremote = 'eth-ws'\n\n[remote.frontends]\n[remote.frontends.'/']\nhttpPath = '/'\nremote = 'router'\nwsPath = '/ws'", mermaid: "flowchart LR\nid1[Method Switch 🔀]\nid2[🔌 eth-ws]\nid3[🌏 eth-http]\nid1 --eth_subscribe()--> id2\nid1 --eth_unsubscribe()--> id2\nid1 --Default()--> id3"},
		{name: "method-filter", title: "Method filtering", summary: "Allow or block RPC method namespaces with regex rules and return -32601.", cuePath: "config/method-filter.cue", toml: "[remote]\n[remote.backends]\n[remote.backends.eth-http]\nname = 'eth-http'\ntype = 'HttpEndpoint'\nuri = 'https://eth-mainnet.example.com/rpc'\n\n[remote.backends.eth-ws]\nname = 'eth-ws'\ntype = 'WsEndpoint'\nuri = 'wss://eth-mainnet.example.com/rpc'\n\n[remote.backends.public]\nmethods = ['debug_.*', 'admin_.*', 'personal_.*']\nmode = 'Deny'\nremote = 'eth-http'\ntype = 'MethodFilter'\n\n[remote.backends.subscriptions]\nmethods = ['eth_(un)?subscribe', 'eth_chainId']\nmode = 'Allow'\nremote = 'eth-ws'\ntype = 'MethodFilter'\n\n[remote.frontends]\n[remote.frontends.http]\nhttpPath = '/'\nremote = 'public'\n\n[remote.frontends.ws]\nremote = 'subscriptions'\nwsPath = '/ws'", mermaid: "flowchart LR\nid1[🌏 eth-http]\nid2[Method Filter 🚧 (Deny)]\nid2 --debug_.* | admin_.* | personal_.*--> id1"},
	]
}
