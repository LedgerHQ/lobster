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
			primary = "internal_node"
			fallback = "external_provider"
			"""
		about:      ["src/main/scala/lobster/remotes/Fallback.scala", "src/test/scala/lobster/remotes/FallbackTest.scala"]
		reviewedAt: "2026-12-03"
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
			Lobster wraps every frontend (`layer="frontend"`) and every endpoint (`layer="backend"`) by default. A `Postgresql` endpoint has `layer="store"`.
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
		summary: "Caches successful JSON-RPC responses for `ttl` and coalesces concurrent identical misses."
		behavior: """
			The cache key is `(name, method, params, metadata)`, so `name` must be unique across the topology.
			A lookup reads all calls of a batch at once. A failed lookup counts as a miss and goes upstream.
			On a hit, `Cache` splices the caller `id` into the cached bytes without JSON re-parsing.
			On concurrent HTTP misses, one supervised upstream producer streams frames into a shared `Singleflight` flight (backed by `Broadcast` / `ReplayTopic`) while all callers (initiator and followers) read uniformly (no `TTFB -> BodyEnd` gap, no duplicate buffering or `cache.put`).
			Set `ttl = "0s"` for pure in-flight deduplication without storing entries (migrating from the removed `Coalesce` backend: use `Cache` with `ttl = "0s"`, or point an existing outer `Cache` directly at the former `Coalesce` child and drop `batchObjectMaxBytes`).
			`store` is the remote that keeps the responses: a `Memory` for this instance, or a `Postgresql` that all instances share.
			To read from memory first, put a `Cache` with a `Memory` in front of a `Cache` with a `Postgresql`. An answer can then be as old as the two `ttl` added together.
			Any block works in front of a store: put `OutlierDetection` or a `Switch` in front of it if you need to.
			When the store is slow or down, reads are misses and writes are dropped: requests go upstream.
			Errored responses, duplicate-ID batch items, and responses over `maxBytes` of a `Memory` (64 MiB for another store) are not cached.
			`Cache` records `lobster_remote_cache_hit_number` with `outcome` (`hit`, `coalesced`, or `miss`).
			"""
		whenToUse: "Put `Cache` in front of read methods and outside `Backpressure` so hits and coalesced misses do not spend tokens."
		minimalToml: """
			[remote.backends.cached_eth]
			type = "Cache"
			name = "eth-cache"
			store = { type = "Memory", maxBytes = 1073741824 }
			ttl = "10s"
			remote = "eth_node"
			"""
		about:      ["src/main/scala/lobster/remotes/Cached.scala", "src/main/scala/lobster/core/Singleflight.scala", "src/main/scala/lobster/core/Broadcast.scala", "src/main/scala/lobster/core/ReplayTopic.scala", "src/main/scala/lobster/cache/FlightRouter.scala", "src/main/scala/lobster/ResponseFrame.scala", "src/main/scala/lobster/cache/ResponseCache.scala", "src/main/scala/lobster/cache/MemoryRemote.scala", "src/main/scala/lobster/cache/RemoteStore.scala", "src/test/scala/lobster/remotes/CachedTest.scala", "src/test/scala/lobster/cache/RemoteStoreTest.scala"]
		reviewedAt: "2026-12-28"
	}

	Memory: {
		summary: "Keeps the responses of `Cache` remotes in the memory of the Lobster process, with Caffeine."
		behavior: """
			Use it as the `store` of a `Cache`. The caches that name the same `Memory` share its `maxBytes`.
			Over `maxBytes`, Caffeine evicts the responses that are the least useful. A restart loses all responses.
			A `Cache` that names a `Memory` directly reads it without a request, so a hit costs almost nothing.
			"""
		whenToUse: "Use `Memory` for short `ttl` values, or in front of a `Postgresql` for the most frequent calls."
		minimalToml: """
			[remote.backends.mem]
			type = "Memory"
			maxBytes = 1073741824

			[remote.backends.cached_eth]
			type = "Cache"
			name = "eth-cache"
			store = "mem"
			remote = "eth_node"
			ttl = "10s"
			"""
		about:      ["src/main/scala/lobster/cache/MemoryRemote.scala", "src/main/scala/lobster/remotes/Cached.scala", "src/test/scala/lobster/remotes/CachedTest.scala"]
		reviewedAt: "2026-12-28"
	}

	Postgresql: {
		summary: "Keeps the responses of `Cache` remotes in a Postgres table that all Lobster instances share."
		behavior: """
			Use it as the `store` of a `Cache`. It answers a call with the stored response, or with an empty result.
			`network` is part of the key, so instances for different chains can share a table.
			A health check creates the table if it does not exist, and runs again every 5 seconds. While it fails, `Cache` does not use the store.
			A read that takes longer than `getTimeout` is a miss. Writes run in the background, for `setTimeout` at most.
			Every 5 minutes, it deletes expired responses, then the oldest ones if they take more than `maxBytes`.
			"""
		whenToUse: "Use `Postgresql` when several Lobster instances ask a paid or slow upstream for the same data."
		minimalToml: """
			[remote.backends.db]
			type = "Postgresql"
			name = "db"
			connectionUri = "postgresql://lobster@db.example.com:5432/lobster"
			network = "evm:1"
			table = "lobster_cache"
			maxConns = 32
			maxBytes = 50000000000
			getTimeout = "1s"
			setTimeout = "2s"

			[remote.backends.shared]
			type = "Cache"
			name = "blocks"
			store = "db"
			remote = "eth_node"
			ttl = "1h"
			"""
		about:      ["src/main/scala/lobster/postgres/PostgresRemote.scala", "src/main/scala/lobster/desc/PostgresUri.scala", "src/main/scala/lobster/cache/RemoteStore.scala", "src/test/scala/lobster/postgres/PostgresRemoteTest.scala"]
		reviewedAt: "2026-12-28"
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
			mode = "Deny"
			methods = ["debug_.*", "admin_.*"]
			remote = "eth_node"
			"""
		about:      ["src/main/scala/lobster/remotes/MethodFilter.scala", "src/test/scala/lobster/remotes/MethodFilterTest.scala"]
		reviewedAt: "2026-12-03"
	}
}
