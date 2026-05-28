@experiment(try)

// Lobster topology — worked example + traces.
//
// A typical Ethereum topology (HTTP for queries, Failover over two WS providers
// for subscriptions) plus traces exercising the invariants from
// topology-invariants.cue. A green `cue vet -c` IS the proof the listed traces
// route correctly. Counterexamples that must fail are kept (commented) at the bottom.
package lobster

// ─── Topology — typical Ethereum mixed-transport setup ──────────────────────────

exampleEndpoints: {
	alchemyHttp: #HttpRemote & {
		name: "alchemy-http"
		uri:  "https://eth-mainnet.g.alchemy.com/v2/REDACTED"
	}
	alchemyWs: #WsRemote & {
		name: "alchemy-ws"
		uri:  "wss://eth-mainnet.g.alchemy.com/v2/REDACTED"
	}
	infuraWs: #WsRemote & {
		name: "infura-ws"
		uri:  "wss://mainnet.infura.io/ws/v3/REDACTED"
	}
}

// Topology shape:
//
//   Instrumented(eth-frontend)
//     └── Switch
//           ├── eth_subscribe    → Failover(alchemy-ws, infura-ws)
//           ├── eth_unsubscribe  → Failover(alchemy-ws, infura-ws)
//           └── default          → Cached(ttl=30s, alchemy-http)
//
// Switch branches are generated from `wsOnlyMethods`, so the operator never
// enumerates methods by hand.
exampleTopology: #Instrumented & {
	name: "eth-frontend"
	inner: #Switch & {
		let subscribeFailover = #Failover & {
			primary:   exampleEndpoints.alchemyWs
			secondary: exampleEndpoints.infuraWs
		}
		let cachedHttp = #Cached & {
			inner:      exampleEndpoints.alchemyHttp
			ttlSeconds: 30
		}
		branches: [
			for m in wsOnlyMethods {
				method: m
				remote: subscribeFailover
			},
		]
		default: cachedHttp
	}
}

// ─── Worked traces ──────────────────────────────────────────────────────────────
// (#Trace / #Traces and the invariants they enforce live in topology-invariants.cue)

traces: #Traces & {
	// === Phase-1-compatible cases (vanilla HTTP queries) ============================

	"case01_query_via_cache_http": {
		description: "HTTP query eth_blockNumber → Switch.default → Cached → alchemy-http."
		topology:    exampleTopology
		request: {id: 1, method: "eth_blockNumber"}
		path: [
			"Instrumented(eth-frontend)",
			"Switch.default",
			"Cached(ttl=30s)",
			"HttpRemote(alchemy-http)",
		]
		pathKinds: ["Instrumented", "Switch", "Cached", "HttpRemote"]
		terminal: exampleEndpoints.alchemyHttp
	}

	"case02_query_via_cache_batch_element": {
		description: "An HTTP-batch element (eth_getBalance), split in the Switch, routed like case01."
		topology:    exampleTopology
		request: {id: 2, method: "eth_getBalance"}
		path: [
			"Instrumented(eth-frontend)",
			"Switch.default",
			"Cached(ttl=30s)",
			"HttpRemote(alchemy-http)",
		]
		pathKinds: ["Instrumented", "Switch", "Cached", "HttpRemote"]
		terminal: exampleEndpoints.alchemyHttp
	}

	// === Phase-2: WS ingress, HTTP egress ===========================================

	"case03_ws_ingress_http_egress": {
		description: """
			WS client sends a query (eth_getBalance). The frontend translates the frame to
			a Shape.Single HttpRequest; the topology is transport-agnostic and routes it to
			HTTP. Shows ingress/egress orthogonality.
			"""
		topology: exampleTopology
		request: {id: 3, method: "eth_getBalance"}
		path: [
			"(WS ingress: parse frame → Shape.Single HttpRequest)",
			"Instrumented(eth-frontend)",
			"Switch.default",
			"Cached(ttl=30s)",
			"HttpRemote(alchemy-http)",
			"(response stream encoded back as WS text frame)",
		]
		pathKinds: ["Instrumented", "Switch", "Cached", "HttpRemote"]
		terminal: exampleEndpoints.alchemyHttp
	}

	// === Phase-2: subscription routed through Failover ==============================

	"case04_subscribe_primary_path": {
		description: "eth_subscribe → Switch[eth_subscribe] → Failover.primary → alchemy-ws. I1+I3 hold."
		topology:    exampleTopology
		request: {id: 4, method: "eth_subscribe"}
		path: [
			"Instrumented(eth-frontend)",
			"Switch[eth_subscribe]",
			"Failover.primary",
			"WsRemote(alchemy-ws)",
			"  ↳ Multiplexer.subscribe → SubKey=(eth_subscribe, ['newHeads'])",
			"  ↳ Topic[ResponseFrame] fans out to attached subscribers",
		]
		pathKinds: ["Instrumented", "Switch", "Failover", "WsRemote"]
		terminal: exampleEndpoints.alchemyWs
	}

	"case05_subscribe_after_failover": {
		description: """
			alchemy-ws gives up → its mux emits one Error frame per pending id. Failover
			replays the eth_subscribe (via req.byID) on infura-ws. The client-facing
			subscriptionId is minted at ingress, so the client sees no id change.
			"""
		topology: exampleTopology
		request: {id: 5, method: "eth_subscribe"}
		path: [
			"Instrumented(eth-frontend)",
			"Switch[eth_subscribe]",
			"Failover.secondary (after primary emitted Error frames)",
			"WsRemote(infura-ws)",
		]
		pathKinds: ["Instrumented", "Switch", "Failover", "WsRemote"]
		terminal: exampleEndpoints.infuraWs
	}

	"case06_unsubscribe_also_ws": {
		description: "eth_unsubscribe (also in wsOnlyMethods) → Failover.primary → alchemy-ws. I1 holds."
		topology:    exampleTopology
		request: {id: 6, method: "eth_unsubscribe"}
		path: [
			"Instrumented(eth-frontend)",
			"Switch[eth_unsubscribe]",
			"Failover.primary",
			"WsRemote(alchemy-ws)",
		]
		pathKinds: ["Instrumented", "Switch", "Failover", "WsRemote"]
		terminal: exampleEndpoints.alchemyWs
	}

	// === Subscription dedup (one upstream subscription for N clients) ===============

	"case07_subscribe_dedup_two_clients_same_subkey": {
		description: """
			Two clients eth_subscribe with identical params. SubscriptionDedup keys on
			(method, canonical(params)): one upstream subscribe frame total, both clients
			attach to the same Topic.
			"""
		topology: exampleTopology
		request: {id: 7, method: "eth_subscribe"}
		path: [
			"Instrumented(eth-frontend)",
			"Switch[eth_subscribe]",
			"Failover.primary",
			"WsRemote(alchemy-ws)",
			"  ↳ Multiplexer.subscribe — SubKey hits existing Topic",
			"  ↳ No upstream frame sent; subscriber attaches to existing Topic",
		]
		pathKinds: ["Instrumented", "Switch", "Failover", "WsRemote"]
		terminal: exampleEndpoints.alchemyWs
	}

	// === Transparent reconnect (within one WsRemote) ================================

	"case08_inmux_reconnect_topic_survives": {
		description: """
			alchemy-ws drops but the mux has NOT exhausted its budget. Topics stay alive;
			the mux reconnects, resubscribes, and re-keys the new subscriptionIds. No Error
			frame is emitted, so the outer Failover never fires — invisible to the topology.
			"""
		topology: exampleTopology
		request: {id: 8, method: "eth_subscribe"}
		path: [
			"… (subscription already open, alchemy-ws drops) …",
			"Instrumented(eth-frontend)",
			"Switch[eth_subscribe]",
			"Failover.primary (mux still reconnecting — no Error emitted)",
			"WsRemote(alchemy-ws)",
			"  ↳ Multiplexer in Reconnecting state",
			"  ↳ Topic preserved; subscriber continues to hold its stream",
		]
		pathKinds: ["Instrumented", "Switch", "Failover", "WsRemote"]
		terminal: exampleEndpoints.alchemyWs
	}
}

// ─── Counterexamples (uncomment inside `traces:` to watch vet fail) ─────────────
//
// COUNTEREXAMPLE A — subscribe routed to HTTP endpoint (violates I1)
//   "BAD_subscribe_to_http": {
//       description: "MUST FAIL — eth_subscribe terminating at alchemy-http."
//       topology:    exampleTopology
//       request:     {id: 100, method: "eth_subscribe"}
//       path:        ["Switch.default", "Cached", "HttpRemote(alchemy-http)"]
//       pathKinds:   ["Switch", "Cached", "HttpRemote"]
//       terminal:    exampleEndpoints.alchemyHttp
//       // vet error: traces.BAD_subscribe_to_http.terminal.kind:
//       //           conflicting values "WsRemote" and "HttpRemote"
//   }
//
// COUNTEREXAMPLE B — Cached on a subscribe path (violates I2)
//   "BAD_cached_subscribe": {
//       description: "MUST FAIL — Cached cannot wrap an infinite stream."
//       topology:    exampleTopology
//       request:     {id: 101, method: "eth_subscribe"}
//       path:        ["Switch", "Cached", "WsRemote(alchemy-ws)"]
//       pathKinds:   ["Switch", "Cached", "WsRemote"]
//       terminal:    exampleEndpoints.alchemyWs
//       // vet error: traces.BAD_cached_subscribe.hasCachedOnPath:
//       //           conflicting values true and false
//   }
//
// COUNTEREXAMPLE C — Failover on a WS-only path ending at an HTTP endpoint (violates I3)
//   "BAD_failover_to_http": {
//       description: "MUST FAIL — a Failover branch on a subscribe path must be WsRemote."
//       topology:    exampleTopology
//       request:     {id: 102, method: "eth_subscribe"}
//       path:        ["Switch", "Failover.secondary", "HttpRemote(alchemy-http)"]
//       pathKinds:   ["Switch", "Failover", "HttpRemote"]
//       terminal:    exampleEndpoints.alchemyHttp
//       // vet error: traces.BAD_failover_to_http.terminal.kind:
//       //           conflicting values "WsRemote" and "HttpRemote"
//   }
