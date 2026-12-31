// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Short Simple English guides for every Lobster remote, anchored to verified source and test files.
// @ref: @/polaris/kb/remotes/schema.cue
// @ref: @/polaris/kb/remotes/remotes.rules.cue
package remotes

remoteGuides: {
	Ref: {
		summary: "Points to a named backend under `[remote.backends]`."
		behavior: """
			`SimpleInterpreter` builds each referenced backend once and caches it in a `StateT` map.
			Two branches that point to the same name share one runtime instance.
			They share the same connection pool, health probe, cache, or token bucket.
			In TOML, write a bare string (`"node1"`) or `{ type = "Ref", name = "node1" }`.
			"""
		whenToUse: "Use `Ref` to reuse one backend or stateful combinator in several branches."
		minimalToml: """
			[remote.backends]
			node1 = { type = "HttpEndpoint", name = "node1", uri = "http://node1:8545" }

			[remote.frontends]
			"/" = { httpPath = "/", remote = "node1" }
			"""
		about:      ["src/main/scala/lobster/SimpleInterpreter.scala", "src/main/scala/lobster/config/toml.scala"]
		reviewedAt: "2026-12-03"
	}

	HttpEndpoint: {
		summary: "Sends JSON-RPC requests over HTTP or HTTPS POST to one upstream node."
		behavior: """
			`HttpEndpoint` uses an http4s Ember client with up to 400 connections per host and GZip support.
			If a connection attempt fails, Lobster retries up to 2 times by default (configurable via `retries`) with a 50 ms delay.
			If `version` is `"V1"`, Lobster adds `"jsonrpc":"2.0"` to each response.
			`HttpEndpoint` records `lobster_remote_http_ttfb` and `lobster_remote_http_inflight`.
			"""
		whenToUse: "Use `HttpEndpoint` for every HTTP or HTTPS JSON-RPC node."
		minimalToml: """
			[remote.backends.eth]
			type = "HttpEndpoint"
			name = "eth-mainnet"
			uri = "https://eth-mainnet.example.com"
			path = "/rpc"
			version = "V2"
			timeout = "30s"
			healthDesc = { type = "Periodic", period = "10s", action = { type = "CheckHttp", path = "/health" } }
			"""
		about:      ["src/main/scala/lobster/remotes/HttpRemote.scala", "src/main/scala/lobster/LobsterClient.scala", "src/main/scala/lobster/SimpleInterpreter.scala"]
		reviewedAt: "2026-12-03"
	}

	WsEndpoint: {
		summary: "Sends JSON-RPC requests and subscriptions to a WebSocket upstream (`ws://` or `wss://`)."
		behavior: """
			For a WebSocket client, Lobster opens one upstream socket per client session and closes it with the client.
			Lobster rewrites request IDs for the upstream and restores the client ID on each reply.
			Notifications stream to the client with socket backpressure.
			If the upstream closes, Lobster closes the client with code `1012`.
			For an HTTP client, Lobster opens a short-lived socket and rejects `*subscribe` calls with `-32600`.
			"""
		whenToUse: "Use `WsEndpoint` for WebSocket nodes and subscription methods such as `eth_subscribe`."
		minimalToml: """
			[remote.backends.eth_ws]
			type = "WsEndpoint"
			name = "eth-ws"
			uri = "wss://eth-mainnet.example.com/ws"
			timeout = "45s"
			healthDesc = { type = "Periodic", period = "15s", action = { type = "CheckJrpcWs" } }
			"""
		about:      ["src/main/scala/lobster/remotes/WsRemote.scala", "src/main/scala/lobster/SimpleInterpreter.scala"]
		reviewedAt: "2026-12-03"
	}

	LoadBalancer: {
		summary: "Sends requests across healthy child remotes in weighted round-robin order."
		behavior: """
			`LoadBalancer` divides weights by their GCD to build a round-robin list.
			On each request, it selects the next healthy child from that list.
			If no child is healthy, Lobster replies with `-32603` (`No remote available`).
			The node is healthy when at least one child is healthy.
			"""
		whenToUse: "Use `LoadBalancer` to split traffic across two or more equivalent nodes."
		minimalToml: """
			[remote.backends.lb]
			type = "LoadBalancer"
			name = "lb"
			strategy = { type = "WeightedRoundRobin" }
			remotes = [
			  { remote = "node1", weight = 2 },
			  { remote = "node2", weight = 1 },
			]
			"""
		about:      ["src/main/scala/lobster/remotes/LoadBalancer.scala", "src/test/scala/lobster/remotes/LoadBalancerTest.scala"]
		reviewedAt: "2026-12-03"
	}

	FallBack: {
		summary: "Sends traffic to `primary` while healthy, or to `fallback` when `primary` is unhealthy."
		behavior: """
			On each request, `FallBack` reads the health state of `primary`.
			If `primary` is healthy, `FallBack` forwards the request to `primary`.
			If `primary` is unhealthy, `FallBack` forwards the request to `fallback`.
			`FallBack` does not inspect JSON-RPC error payloads.
			If both children are unhealthy, Lobster replies with `-32603`.
			"""
		whenToUse: "Use `FallBack` for health-driven failover between a primary node and a backup node."
		minimalToml: """
			[remote.backends.fb]
			type = "FallBack"
			name = "fb"
			primary = "internal_node"
			fallback = "external_provider"
			"""
		about:      ["src/main/scala/lobster/remotes/Fallback.scala", "src/test/scala/lobster/remotes/FallbackTest.scala"]
		reviewedAt: "2026-12-03"
	}

	Mirror: {
		summary: "Copies HTTP requests to a healthy shadow while the primary serves the client."
		behavior: """
			Only `primary` determines health and returns responses. WebSocket requests go only to `primary`.
			`Mirror` copies each HTTP request or batch once, including writes. Restrict the shadow to safe methods before use.
			Set a periodic health check on `shadow`. An unhealthy shadow or a full concurrency limit skips the copy without queuing it.
			Each instance drains up to `maxConcurrent` copies (default 64) in the background. Each copy times out after `timeout` (default 30s).
			Check `lobster_mirror_request_number` by `remote.name` and `outcome`: `unhealthy`, `saturated`, `failed`, `timeout`, or `drained`.
			A drained response can contain JSON-RPC errors.
			"""
		whenToUse: "Compare a candidate backend with the primary using live HTTP traffic."
		minimalToml: """
			[remote.backends.compare]
			type = "Mirror"
			name = "compare"
			primary = "current"
			shadow = "candidate"
			"""
		about:      ["src/main/scala/lobster/remotes/Mirror.scala", "src/test/scala/lobster/remotes/MirrorTest.scala"]
		reviewedAt: "2026-12-31"
	}

	JrpcFailover: {
		summary: "Replays JSON-RPC error responses from `primary` on `fallback`."
		behavior: """
			If only one child is healthy, `JrpcFailover` sends the request directly to that child.
			When both children are healthy, it sends the request to `primary` and inspects each response frame.
			Successful responses stream straight to the client.
			Errored items replay on `fallback`, except error codes in `nonFailoverErrorCodes`.
			Set `mode` to `"All"` (both healthy, default) or `"Any"` (either healthy).
			"""
		whenToUse: "Use `JrpcFailover` to replay missing-state errors from a full node onto an archive node."
		minimalToml: """
			[remote.backends.fo]
			type = "JrpcFailover"
			name = "fo"
			primary = "full_node"
			fallback = "archive_node"
			mode = "Any"
			nonFailoverErrorCodes = [-32602, 3]
			"""
		about:      ["src/main/scala/lobster/remotes/Failover.scala", "src/test/scala/lobster/remotes/FailoverTest.scala"]
		reviewedAt: "2026-12-03"
	}

	Switch: {
		summary: "Routes JSON-RPC calls to branches by method name (exact match or regex)."
		behavior: """
			In `Exact` mode (default), `Switch` looks up each method in a map.
			In `Regexp` mode, `Switch` tests patterns in order and picks the first match.
			Unmatched methods go to `default`.
			For mixed batches, `Switch` splits items by target remote, sends them in parallel, and merges complete response objects.
			Set `healthMode` to `AlwaysEnabled` (default), `AnyHealthy`, or `AllHealthy`.
			"""
		whenToUse: "Use `Switch` to send specific methods to specialized backends (archive, MEV, WebSocket, or cache)."
		minimalToml: """
			[remote.backends.router]
			type = "Switch"
			name = "router"
			routing = "Exact"
			healthMode = "AnyHealthy"
			default = "regular_node"
			remotes = [
			  { name = "eth_sendRawTransaction", remote = "mev_node" },
			]
			"""
		about:      ["src/main/scala/lobster/remotes/Switch.scala", "src/test/scala/lobster/remotes/SwitchOnJrpcMethodTest.scala"]
		reviewedAt: "2026-12-03"
	}

	QueryParamSwitch: {
		summary: "Routes the whole HTTP request by one query parameter value."
		behavior: """
			`QueryParamSwitch` reads the query parameter named `key` from the request URL.
			If the value matches an entry in `remotes`, it forwards the request to that branch.
			Otherwise, it forwards the request to `default`.
			Because the parameter applies to the full HTTP request, batches stay together.
			"""
		whenToUse: "Use `QueryParamSwitch` when callers pick a backend via URL query parameter (for example `?mev=true`)."
		minimalToml: """
			[remote.backends.qp]
			type = "QueryParamSwitch"
			name = "qp"
			key = "mev"
			default = "regular_node"
			remotes = [
			  { value = "true", remote = "mev_node" },
			]
			"""
		about:      ["src/main/scala/lobster/remotes/Switch.scala", "src/test/scala/lobster/remotes/SwitchOnQueryParamTest.scala"]
		reviewedAt: "2026-12-03"
	}

	Rewrite: {
		summary: "Replaces JSON-RPC method names before it forwards the request."
		behavior: """
			`Rewrite` maps each call method through `mapping` and leaves unlisted methods unchanged.
			It works on single requests and batches.
			It delegates its health state to the wrapped remote.
			"""
		whenToUse: "Use `Rewrite` when a client and an upstream node use different method names."
		minimalToml: """
			[remote.backends.compat]
			type = "Rewrite"
			name = "compat"
			remote = "upstream"
			mapping = { "eth_getBlockByNumber" = "custom_getBlock" }
			"""
		about:      ["src/main/scala/lobster/remotes/Rewrite.scala", "src/main/scala/lobster/SimpleInterpreter.scala"]
		reviewedAt: "2026-12-03"
	}

	Instrumented: {
		summary: "Records OpenTelemetry request, batch, and health metrics for a wrapped remote."
		behavior: """
			`Instrumented` records `lobster_incoming_request_number`, `lobster_remote_batch_number`, `lobster_remote_batch_duration`, `lobster_remote_request_number`, and `lobster_remote_health`.
			Lobster wraps every frontend (`layer="frontend"`) and every endpoint (`layer="backend"`) by default.
			An explicit `Instrumented` node adds `layer="backend"` metrics on any intermediate combinator.
			"""
		whenToUse: "Use `Instrumented` to monitor an intermediate combinator such as a `LoadBalancer` or `JrpcFailover`."
		minimalToml: """
			[remote.backends.obs_lb]
			type = "Instrumented"
			name = "mainnet-pool"
			remote = "lb"
			"""
		about:      ["src/main/scala/lobster/remotes/Instrumented.scala", "src/main/scala/lobster/Instruments.scala", "src/test/scala/lobster/remotes/PerMethodMetricsTest.scala"]
		reviewedAt: "2026-12-03"
	}

	Cache: {
		summary: "Reuses successful JSON-RPC responses and combines identical concurrent HTTP requests."
		behavior: """
			`Cache` reads a batch from `store` and sends only the misses to `remote`.
			The `store` field names a store in `remote.stores`. Only caches can use stores.
			The key includes the method, parameters, and query metadata. The cache reuses the response bytes with each caller's ID.
			`Memory` keeps entries in one process. `Postgresql` shares them across instances with the same table, network, and store name.
			The optional `backpressure.maxConcurrent` limit applies to all caches that use the store in one process.
			Each batch read and each write uses one slot. If all slots are busy, the cache sends requests upstream and skips writes.
			Caches that reference the same store share responses. The cache that writes a response sets its expiration time with `ttl`.
			Use separate stores if the same call can produce different answers on different upstreams.
			If the store fails, `Cache` sends the calls upstream. A failed write does not change the client response.
			Each request reads the store independently. A batch looks up each distinct key once.
			On a hit, `Cache` returns the stored response directly.
			On a miss, identical HTTP calls within one `Cache` can share an in-flight upstream request.
			Each caller receives its own JSON-RPC `id`.
			With `ttl = "0s"`, `Cache` skips store reads and writes but still combines concurrent HTTP requests.
			`Cache` records `lobster_remote_cache_hit_number` with `outcome` (`hit`, `coalesced`, or `miss`).
			"""
		whenToUse: "Put `Cache` in front of read methods and outside `Backpressure` so hits and coalesced misses do not spend tokens."
		minimalToml: """
			[remote.backends.cached_eth]
			type = "Cache"
			name = "eth-cache"
			ttl = "10s"
			remote = "eth_node"
			store = "memory"

			[remote.stores.memory]
			strategy = { type = "Memory", maxBytes = 67108864 }
			backpressure = { maxConcurrent = 64 }
			"""
		about:      ["src/main/scala/lobster/remotes/Cached.scala", "src/main/scala/lobster/core/Singleflight.scala", "src/main/scala/lobster/response/FlightRouter.scala", "src/main/scala/lobster/remotes/store/StoreStrategy.scala", "src/main/scala/lobster/remotes/store/Memory.scala", "src/main/scala/lobster/remotes/store/Postgresql.scala", "src/test/scala/lobster/remotes/CachedTest.scala"]
		reviewedAt: "2026-12-31"
	}

	Backpressure: {
		summary: "Limits the request rate of a remote with a `TokenBucket` strategy."
		behavior: """
			Each JSON-RPC call takes 1 token, all-or-nothing for a batch.
			If the bucket has enough tokens, Lobster forwards the request.
			Otherwise, Lobster replies with JSON-RPC error `-32005` and HTTP `429` without calling upstream.
			`TokenBucket` refills to `capacity` on a wall-clock grid (`interval <= 1 day`, optional `time` and `zone`).
			`Backpressure` records `lobster_backpressure_tokens_available` and `lobster_backpressure_rejected_number`.
			"""
		whenToUse: "Use `Backpressure` to enforce a provider quota or protect an upstream node from spikes."
		minimalToml: """
			[remote.backends.guarded]
			type = "Backpressure"
			name = "provider-quota"
			remote = "paid_node"
			strategy = { type = "TokenBucket", capacity = 100000, refresh = { interval = "24h", time = "00:00:00", zone = "UTC" } }
			"""
		about:      ["src/main/scala/lobster/remotes/Backpressure.scala", "src/main/scala/lobster/remotes/TokenBucket.scala", "src/test/scala/lobster/remotes/BackpressureTest.scala"]
		reviewedAt: "2026-12-03"
	}

	OutlierDetection: {
		summary: "Temporarily ejects a failing remote via its `Check` after consecutive upstream errors."
		behavior: """
			`OutlierDetection` watches each response chunk for upstream failures (HTTP `4xx`/`5xx`, transport errors, and optional `jrpcErrorCodes`, minus `nonErrorHttpStatusCodes`).
			After `consecutiveFailures` errors in a row, `OutlierDetection` sets `healthCheck` to `false` for `min(baseEjectionTime * ejectionCount, maxEjectionTime)`.
			A single supervised timer re-admits the child after the ejection window, and any successful response resets the backoff count.
			"""
		whenToUse: "Place `OutlierDetection` around each upstream peer of a `LoadBalancer`, `FallBack`, or `JrpcFailover` so failing nodes are temporarily excluded from routing."
		minimalToml: """
			[remote.backends.node1_guarded]
			type = "OutlierDetection"
			name = "node1_guarded"
			remote = "node1"
			"""
		about:      ["src/main/scala/lobster/remotes/OutlierDetection.scala", "src/test/scala/lobster/remotes/OutlierDetectionTest.scala"]
		reviewedAt: "2026-12-10"
	}

	Deny: {
		summary: "Rejects every JSON-RPC call with `-32601 Method not found`."
		behavior: """
			`Deny` returns a policy error (`-32601`) for every call without touching an upstream node.
			Lobster logs policy errors at `DEBUG` level only.
			`Deny` is always healthy (`Check.always`).
			"""
		whenToUse: "Use `Deny` as the `default` branch of a `Switch` to allow only listed methods."
		minimalToml: """
			[remote.backends.deny_all]
			type = "Deny"
			name = "deny_all"
			"""
		about:      ["src/main/scala/lobster/remotes/Deny.scala", "src/test/scala/lobster/remotes/DenyTest.scala"]
		reviewedAt: "2026-12-03"
	}

	MethodFilter: {
		summary: "Allows or blocks JSON-RPC methods by full-string regex patterns."
		behavior: """
			`MethodFilter` tests each method against every regex in `methods` with full-string matching.
			In `Allow` mode, matching methods pass to `remote`.
			In `Deny` mode, matching methods receive `-32601`.
			In a mixed batch, blocked items get `-32601` and allowed items go to `remote`.
			Invalid regex patterns fail when Lobster parses the TOML file.
			"""
		whenToUse: "Use `MethodFilter` to block `debug_.*` and `admin_.*`, or to expose only `eth_.*`."
		minimalToml: """
			[remote.backends.safe_rpc]
			type = "MethodFilter"
			name = "safe_rpc"
			mode = "Deny"
			methods = ["debug_.*", "admin_.*"]
			remote = "eth_node"
			"""
		about:      ["src/main/scala/lobster/remotes/MethodFilter.scala", "src/test/scala/lobster/remotes/MethodFilterTest.scala"]
		reviewedAt: "2026-12-03"
	}
}
