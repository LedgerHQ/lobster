# WebSocket Design

**Date:** 2026-05-28
**Context:** Implementing websocket support on Lobster.

---

## Abstract

Lobster currently handles only HTTP traffic. Ethereum-compatible nodes (and many other chains) also expose a WebSocket endpoint for **subscription-based methods** — `eth_subscribe` / `eth_unsubscribe` — that cannot be served over HTTP: the upstream response is an infinite stream of notifications that HTTP cannot represent.

To support subscriptions, Lobster needs both a **WS ingress** (accepting WS connections from clients) and a **WS egress** (maintaining a persistent connection to the upstream node). The approach keeps the existing `HttpRemote` path entirely untouched and adds a second endpoint, `WsRemote`, that holds one shared, multiplexed connection per backend. Sharing is mandatory — providers cap the number of concurrent WS connections per API key, so each subscription cannot own its own socket. The ingress and egress transports are independent: a client on WS can still have its non-subscription queries served over HTTP.

This document covers:

- **Design principles** — orthogonality of ingress/egress transports, two-endpoint model, and mandatory connection multiplexing
- **Technology choices** — WS server (Ember) and WS client (http4s Netty) on JVM
- **Frontend (ingress)** — frame contract, batch rejection, slow-consumer policy
- **Backend (egress / `WsRemote`)** — id correlation and minting, per-subscription lifecycle, reconnection strategy, and method classification
- **`Remote` contract** — uniform RPC-in / stream-out interface, and where topology safety lives (Polaris CUE invariants, not the Scala algebra)
- **Configuration model** — `type`-discriminator dispatch (`Endpoint` vs `WsEndpoint`), dual-endpoint topology via `Switch`
- **Protocol matrix** — allowed ingress/egress transport combinations
- **Cross-cutting concerns** — metrics, authentication, health checks
- **RPC-first direction** — planned removal of HTTP-shaped types from the `Remote` algebra

---

## Design principles

### 1. Ingress and egress are orthogonal transports

The protocol used between the **client and Lobster's frontend** is independent from the protocol used between **Lobster's backend layer and the upstream node**. Concretely:

- A client connecting over WS may have its **non-subscription queries** served by an HTTP upstream — the ingress transport is independent of the egress transport.
- Subscriptions always require a WS upstream, whatever the client's ingress transport.

Two hard constraints, one in each direction:

- **Subscriptions require WS egress.** `eth_subscribe` / `eth_unsubscribe` cannot be served over HTTP (an HTTP response can't hold an infinite stream). Enforced by the Polaris CUE topology invariants (§4), not by the `Remote` trait.
- **WS egress carries subscription-class methods only.** Bulk queries and JSON-RPC batches **must stay on HTTP** — they are never routed to a `WsRemote`. Reason: a WebSocket *message cannot be chunked* the way an HTTP body can. The upstream node sends each reply as one atomic frame materialised whole in heap. We mitigate this by carrying only small subscribe acks and per-notification payloads over WS, and by **scanning the frame only for its routing envelope** (`id` or `params.subscription`) — never building a full AST over the `result`. A bulk `result` on WS would still mean a whole large payload in heap, which is why it stays on HTTP.

> **Scope:** Lobster is **chain-agnostic**. The set of WS-only (subscription) methods is **declared in the topology config** (the operator routes them to a `WsRemote` via a `Switch`, §5), not hardcoded in the core. The Ethereum method names (`eth_subscribe`, `eth_unsubscribe`, `eth_subscription`) used throughout this document are **examples**. The notification routing key (`params.subscription`) is the JSON-RPC pub/sub convention shared across chains, not Ethereum-specific.

### 2. Two distinct endpoint Remotes — `HttpRemote` and `WsRemote`

`Remote.apply` already returns `Stream[IO, ResponseFrame]` in the response body — a stream that may be finite or infinite. A WebSocket subscription is a JSON-RPC call whose response stream never terminates until the caller releases it.

WS support is added as a **second endpoint `Remote`**, `WsRemote`, sitting next to the existing `HttpRemote`. Both implement the same `Remote` trait, so every existing combinator (`Failover`, `LoadBalancer`, `Switch`, `Rewrite`, `Instrumented`) composes over them with no change.

- `HttpRemote` (unchanged) — HTTP request/response, finite response stream.
- `WsRemote` (new) — single multiplexed WS connection, possibly-infinite response stream.

**Why two endpoints rather than one bi-transport endpoint:**

- Each endpoint stays atomic and single-responsibility, matching the existing "small composable Remotes" algebra.
- `HttpRemote` is untouched → zero regression on the proven query path.
- The transport split lives in the **topology** (a `Switch`), visible in config — not hidden inside an endpoint.
- HTTP and WS often have **different provider cardinalities** (e.g. 3 HTTP providers, 2 WS providers). Only separate endpoints let you compose `Cached`/`LoadBalancer`/`Switch` independently per transport. (`Failover` does **not** apply to WS subscriptions — a live subscription cannot be replayed on another provider; see §3.4.)

The transport split is **not** a runtime concern smeared across config: the `Switch` routes the configured WS-only methods to the WS endpoint (see §5).

### 3. One persistent upstream WS connection per backend, shared across all clients

**Connection multiplexing is mandatory, not an optimisation.** The concurrent distinct subscription cardinality is effectively unbounded; providers, meanwhile, **cap concurrent WS connections** per API key. By the pigeonhole principle, many subscriptions **must** share one connection. One-connection-per-subscription cannot scale under the cap; multiplexing the connection is forced. The cost it imposes — scanning each frame for its routing key — is accepted (see §3.1).

**Each client subscription maps 1:1 to an upstream subscription.** Lobster does **not** deduplicate identical `(method, params)` across clients in v1: two clients subscribing to `newHeads` produce two upstream subscriptions on the same shared connection. This keeps the mux simple — no fan-out, no per-key refcounting, no subscribe/unsubscribe race — at the cost of duplicated upstream subscriptions. (Dedup is a possible later optimisation; it is deliberately out of scope here.)

Three topologies were considered:

| Strategy                                                           | Pros                                                                                         | Cons                                                                                                                                    | Verdict    |
| ------------------------------------------------------------------ | -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| One connection per backend, multiplexed (1:1 subscription mapping) | Minimal upstream connection count; stays under the node's per-key connection cap; simple mux | Needs id-correlation; head-of-line within one socket; no dedup (duplicated upstream subs)                                               | **Chosen** |
| One connection per Lobster client (tunnel)                         | No demux logic                                                                               | Multiplies upstream connections by client count; blows provider connection caps                                                         | Rejected   |
| One connection per subscription                                    | No demux within a socket                                                                     | **Connection explosion** — providers cap concurrent WS connections per API key; thousands of long-lived subscriptions blow it instantly | Rejected   |

The deciding factor is the **provider-side connection cap** — sharing one connection across many subscriptions is a correctness requirement, not an optimisation. Head-of-line blocking on the single socket is the residual downside, small because WS carries per-notification payloads, not bulk query results. If HoL ever bites, the lever is a **bounded pool of multiplexed connections per backend** — still multiplexed (the cap forbids per-subscription sockets), just sharded for isolation. Out of scope for v1.

---

## 1. Technology choices

### WS server (frontend side)

**Ember** supports `WebSocketBuilder2[IO]` for the server side. Already available via the existing `http4s-ember-server` dependency.

### WS client (backend side)

http4s integration matrix on JVM:

| Backend | WS Client (JVM) | WS Server (JVM) |
| ------- | --------------- | --------------- |
| Ember   | ❌               | ✅               |
| Netty   | ✅               | ❌               |

Ember has no WS client on JVM. We use `http4s-netty-client` (`NettyWSClient[IO]`) — the Netty-backed WS client for http4s. It shares the same Netty event-loop as the rest of the Netty stack and stays on the CE compute pool, avoiding the external selector thread introduced by the JDK Http Client.

The Ember HTTP client (`LobsterClient`) is kept for HTTP traffic. The two clients are independent.

### `ignoreInvalidCert` for WS backends

The Netty WS path requires a custom `SslContext` to replicate the HTTP side's insecure TLS option. **This path must be gated and logged loudly at startup** — it disables both certificate validation and hostname identification, and must only be used in dev/test environments.

---

## 2. Ingress (frontend WS)

The frontend accepts a WS upgrade on a configured path, and translates frames to / from the existing `Remote` pipeline.

### Frame contract

- **One WS frame = one JSON-RPC request object.** No batching over WS.
- A multi-element JSON array in a frame is **rejected** with a JSON-RPC error reply (`-32600 Invalid Request, batches not supported on WebSocket`).
- Each frame becomes a `RequestBody(Shape.Single, ...)` — there is no `Shape.Multiple` on the WS ingress path.

### HTTP-ingress batch containing a subscribe method

A JSON-RPC batch over HTTP that mixes regular queries with a subscribe method is rejected at the frontend with `-32600`. The reasoning: an HTTP response cannot carry an infinite stream as one element of a JSON array. The check is a membership test against the configured WS-only method set (§3.5).

### Response drain

A WS connection produces a single merged response stream per client. A slow client must **not** propagate backpressure to the shared upstream socket — that would head-of-line-block every other subscription on the same connection. Instead each subscription has a bounded queue with a **drop-newest** policy and a metric (§3.2).

---

## 3. Egress (backend WS) — the `WsRemote` endpoint

`WsRemote` is the new endpoint `Remote` that holds **one persistent multiplexed WS connection** to a backend node. It speaks the full `Remote` interface, so it composes with every existing combinator. It routes purely on frame structure — it maintains no method-level knowledge.

Batches never reach a `WsRemote` — they stay on HTTP (Design principle 1). If a `Shape.Multiple` body ever arrives (topology misconfiguration), it is rejected with a JSON-RPC error.

### 3.1 Id correlation

The upstream WS connection interleaves three frame types: **method responses**, **subscription notifications**, and server pings. The router tells them apart by **structure**, not by method name:

- a frame with a **top-level `id`** (and no `params.subscription`) is a **response** — a subscribe ack, or a one-shot ack such as an unsubscribe;
- a frame with **no top-level `id`** but a **`params.subscription`** field is a **notification** (the JSON-RPC pub/sub convention);
- pings/pongs are framing-level.

**Request ids are minted by Lobster, not proxied.** The connection is *shared* across all clients, so the `id` a client puts in its frame is **not** unique on the socket — two clients can each send `id:1`. Lobster therefore owns the upstream id namespace: it mints a fresh monotonic `UpstreamID` per outgoing request, **splices** it into the frame's `id` on the way out, and **splices the client's original id back** into the ack on the way in.

The multiplexer keeps two indexes: one keyed by `UpstreamID` for requests awaiting their subscribe ack, and one keyed by `subscriptionId` for active subscriptions routing notifications. The ack is the pivot: it arrives with the `UpstreamID` and carries the server-assigned `subscriptionId`, migrating the entry from the first index to the second.

The upstream `subscriptionId` is *not* minted: it is server-assigned and unique on the connection, so notifications are routed and forwarded with it **raw**.

![Mux WS — id minté + splice, routage structurel, migration awaitingAck → subscriptions](ws-mux-call-flow.png)

The diagram shows the two flows end-to-end: two clients sending the **same** `id:1` over the shared socket (the collision that forces minting), Lobster splicing minted `UpstreamID`s outbound and restoring the client id inbound, the ack migrating the entry `awaitingAck → subscriptions`, notifications routed by `subscriptionId` (no splice), and an unsubscribe as just another request.

**Routing-scan cost.** Finding the routing key costs `O(byte position of the key)`. JSON field order is not guaranteed, so the pathological case (key after a large `result`) degrades to scanning the whole frame. A **scan cap** bounds the CPU: if the routing key is not found within `N` KB, drop the frame and increment `lobster_ws_scan_drops` rather than scan an arbitrarily large body.

### 3.2 Per-subscription lifecycle

Each client subscribe is independent: it opens **one** upstream subscription and **one** downstream stream. There is no coalescing across clients (§3), so no shared fan-out and no per-key refcounting.

Two behaviours are explicit:

- **Slow-consumer policy.** Each subscription's queue is **bounded**. On overflow the policy is **drop-newest + metric** (`lobster_ws_drops`) — *not* blocking, because the router is the single reader of the shared socket and blocking on one slow consumer would head-of-line-block every other subscription on that connection. Unbounded queues are not allowed (OOM risk under notification storms).
- **Unsubscribe.** A client `unsubscribe` or a stream release sends the upstream `unsubscribe` for that single `subscriptionId` and drops its entry. Because the mapping is 1:1, this never affects another client.

### 3.3 Batch handling on a WS upstream

By default HTTP batches stay on HTTP (Design principle 1); WS ingress is one object per frame (§2); and HTTP-ingress batches containing a subscribe method are rejected at the frontend (§2). A `WsRemote` receiving a `RPCRequest.Batch` under this default configuration rejects it with a JSON-RPC error (topology misconfiguration).

The controlled exception is `batchCompatible = false` (§3.6): when a node's WS endpoint does not support JSON-RPC batches natively, the `WsRemote` explodes the batch into individual single requests, sends them concurrently, and reassembles the responses before returning — so the caller still sees a batch-shaped result.

### 3.4 Reconnection on failure (no cross-provider failover)

**A live subscription cannot be failed over to another provider.** Failover only makes sense for a request that can be *replayed* — a subscription is a continuous stream tied to one connection, and a secondary would mint a different `subscriptionId` and start a fresh stream with a gap. So there is **no `WsFailover`**, and the generic `Failover` is not placed on a WS subscription path. The only resilience mechanism for subscriptions is **reconnection to the same backend.**

#### Transparent reconnect — within one `WsRemote` (mux-level)

A transient drop (network blip, server restart) is absorbed by the mux without the stream ending:

1. The multiplexer enters a `Reconnecting` state.
2. Subscription streams **stay alive** — downstream subscribers observe a quiet gap, not a stream end.
3. A new WS connection to the **same** backend is established (with backoff).
4. Every active subscription is re-issued as a subscribe, getting new upstream `subscriptionId`s. The mux re-keys onto the new ids and keeps feeding the existing per-subscription queues. Notifications resume.

#### Permanent failure

When the mux **gives up** (reconnect budget exhausted), each affected subscription stream is completed with a final `ResponseFrame.Error`. The client sees its subscription end with an error and is responsible for re-subscribing.

> **Known limitation (deliberate trade).** A transparent reconnect re-subscribes upstream and gets a **new** `subscriptionId`. With raw proxying, the stream survives the gap but the id a client observes in post-reconnect notifications can change. Keeping the id byte-stable would require rewriting `params.subscription` on every frame — explicitly avoided in v1.

### 3.5 WS method classification (configured, chain-agnostic)

Lobster is chain-agnostic. The WS surface is **configuration**, not hardcoded chain knowledge:

- **WS-only (subscription) methods** are declared in the topology config and routed to a `WsRemote` via a `Switch` (§5). They cannot be served over HTTP.
- **Notifications** carry the routing key at `params.subscription` — the JSON-RPC pub/sub convention shared across chains. The router recognises a notification **structurally** (no top-level `id`, a `params.subscription` present), so the notification method name is **not** used for routing.
- **All regular query methods** are routed to `HttpRemote` by topology choice — for performance, not because WS cannot serve them.

The configured method set is consulted **only at the edges**: the `Switch` (§5) routes WS-only methods to `WsRemote`; the HTTP-ingress batch rejection (§2) checks against the subscribe set. The multiplexer router and `WsRemote` consult nothing — they dispatch purely on frame structure.

Porting to another chain = supply a different `WsMethods` config value. The scanner and routing stay unchanged.

### 3.6 Batch explosion — `batchCompatible` parameter

`WsRemote` exposes a parameter `batchCompatible: Boolean` (default `true`).

**`batchCompatible = true` (default).** A `RPCRequest.Batch` is forwarded to the upstream as a single WS frame containing the JSON-RPC batch array. The upstream replies with a single frame containing an array of responses. This is the default: most WS-capable nodes that accept batches handle them natively.

**`batchCompatible = false`.** The upstream WS endpoint does not speak JSON-RPC batches. When a `RPCRequest.Batch(bodies)` arrives the mux **explodes** it into `bodies.length` individual `RPCRequest.Single` requests and sends them **concurrently** on the shared connection — each going through the standard id-minting path (§3.1). Once all N responses have been received they are **reassembled in the original request order** (each sub-request's slot is matched by its minted `UpstreamID`) and emitted as N `ResponseFrame`s, in sequence, on the returned stream — identical in shape to what a native batch response would have produced.

Reassembly invariants:

- Each sub-request awaits exactly **one** `ResponseFrame` (it is a point-to-point call, not a subscription; the entry is removed from `awaitingAck` on receipt).
- If a sub-request times out or the connection drops before its ack, the corresponding slot emits a `ResponseFrame.Error`; the rest of the batch is still assembled and emitted — a single sub-failure does not collapse the whole batch.
- The reassembled stream terminates after emitting all N frames.

The `batchCompatible` flag is declared on the `Endpoint` in the topology config (§5):

```toml
[remote.backends]
alchemy-ws = { type = "Endpoint", uri = "wss://...", batchCompatible = false }
```

> **Why default `true`?** Silently exploding batches on a node that *does* support them would work but wastes round-trips and head-of-line capacity; the operator must opt in explicitly when the upstream is known to be batch-incompatible.

---

## 4. The `Remote` contract — uniform, RPC-in / stream-out

A `Remote` has **one** job: take a JSON-RPC request (single or batched) and return a stream of JSON-RPC responses. Nothing more — no transport, no capability, no per-method classification on the trait.

```cue
import "ledger.com/lobster/polaris/components/lobster"

// #RPCRequest — the two arities accepted by every Remote.
// Single carries one JSON object; Batch a non-empty list of objects.
// Returns Stream[IO, lobster.#ResponseFrame].
// lobster.#RequestID / lobster.#IDContext / lobster.#ResponseFrame are
// stable types — defined in polaris/components/lobster/scalars.cue
// and polaris/components/lobster/response.cue.
#RPCRequest:
	{type: "Single", body: _} |
	{type: "Batch", bodies: [_, ...]}
```

The response is a `Stream[IO, ResponseFrame]`, which uniformly covers a single response, a batch, and a subscription. `HttpRemote` happens to produce a finite stream; `WsRemote` a possibly-infinite one. **The interface does not distinguish them.** `RPCRequest.Single` and `RPCRequest.Batch` carry the two arities; there is deliberately **no** `supports(method)` / `arity` on `Remote`.

> Today the codebase still uses the HTTP-shaped `apply(req: HttpRequest)` as a stopgap; WS code fabricates a synthetic `HttpRequest`. The shape — request value in, frame stream out — is identical. The planned RPC-first migration is described in the last subsection below.

### Where the "subscribe can't go to HTTP / through Cached" safety lives

That is a **topology** property, checked at the topology layer — the Polaris CUE model, **not** the Scala `Remote` algebra. `topology-invariants.cue` mechanises it as `cue vet -c` constraints over routed traces:

- **I1** — a WS-only method terminates at a `WsRemote`.
- **I2** — a WS-only path never passes through `Cached` (it would buffer an unbounded stream → OOM).
- **I3** — if a `Failover` appears on a WS-only path, both branches must resolve to a `WsRemote`.

The Scala side stays dumb-simple. A misconfiguration that escapes the CUE check degrades to ordinary behaviour (a subscribe routed to an HTTP upstream yields an error frame) — there is no new failure mode to model on the trait. The one genuinely dangerous case (an infinite stream reaching `Cached`) is exactly what **I2** forbids by construction.

### CUE model — `#Remote` evolution and topology invariants

The import and the two types below live in `polaris/components/lobster/` (see delta
files for destination details). All ```` ```cue ```` blocks in this document form one
check-group validated by `cue-extended lint`.

```cue
// Evolved #Remote union — adds #WsEndpoint to the existing disjunction.
// In polaris/components/lobster/remote.cue: add | #WsEndpoint.
#Remote:
	lobster.#Remote |
	#WsEndpoint

// #WsSubscriptionRemote — Remote variants safe on a WS subscription method path.
// Used as a membership predicate by the cue-extended lint rule that enforces I1/I2/I3
// over concrete topology values. Operators use a plain Switch — no specialised type.
//   #Cache excluded        I2 — buffering an unbounded stream causes OOM
//   #FallBack excluded     I3 — live subscription cannot be replayed on a fallback
//   #JrpcFailover excluded I3 — same reason
#WsSubscriptionRemote:
	#WsEndpoint |
	lobster.#Ref |
	lobster.#LoadBalancer |
	lobster.#Switch |
	lobster.#QueryParamSwitch |
	lobster.#Rewrite |
	lobster.#Instrumented
// #Cache excluded        (I2)
// #FallBack excluded     (I3)
// #JrpcFailover excluded (I3)
```

### RPC-first direction — planned removal of `HttpRequest`

WS support exposes a latent design wart: the whole `Remote` algebra is signed in an **HTTP-shaped** type. The end-state is **RPC-first** — the `Remote` pipeline speaks only JSON-RPC, and the *transport* (HTTP vs WS, query-string parsing, status codes) is resolved **only at the frontend**. `HttpRequest` / `HttpResponse` are removed.

#### The wart

Three HTTP-specific fields (`uri`, `queryParams`, `HttpResponse.status`) ride through **every** combinator even though none of them is intrinsically HTTP. On a WS frame they are meaningless: no per-request URI, no query string, no HTTP status. WS support is forced to fabricate an `HttpRequest` with synthetic values just to push a WS frame through the topology — proof the boundary type is wrong.

#### Target contract

```cue
// #Metadata — opaque routing context on RPCRequest.Single (replaces uri/queryParams).
// The frontend fills it from transport context; no combinator may read it directly.
//   HTTP frontend → protocol "http", uri from request line, queryParams URL-encoded.
//   WS frontend   → protocol "ws"; uri and queryParams are absent.
// QueryParamSwitch becomes MetadataSwitch keyed on any metadata field.
#Metadata: {
	protocol?:    "http" | "ws"
	uri?:         string
	queryParams?: string
}

// #RPCRequest target form: Single gains metadata for transport-neutral routing.
// Batch has no metadata — batches come from HTTP only and routing is pre-resolved.
#RPCRequestRpcFirst:
	{type: "Single", body: _, metadata?: #Metadata} |
	{type: "Batch", bodies: [_, ...]}
```

- **`uri` dropped** — the frontend holds it for its own logs; no combinator reads it.
- **`queryParams` → opaque `metadata: Map[String, String]`** on `RPCRequest.Single` — the frontend fills it from transport context (HTTP: query params; WS: connection attributes or empty). `QueryParamSwitch` becomes a transport-neutral `MetadataSwitch`.
- **`HttpResponse.status` removed; outcome folded into `ResponseFrame`** — `HttpRemote` maps a non-2xx upstream status to in-band `Error` frames. The frontend derives the HTTP response code from frames at egress. `Failover`'s `status.isSuccess` gate is dropped — a primary returning 503 now triggers failover to the secondary (more correct semantics).
- **`IO[RouteResult]` → `Stream[IO, ResponseFrame]` directly** — `RouteResult.NotFound` becomes a stream that immediately emits a `ResponseFrame.Error(-32601)`. The wrapping `IO` layer disappears.

#### Interaction with the current WS implementation

The full refactor is **not** a current deliverable, but the WS implementation must not work against it:

- Until the rename lands, WS ingress wraps each frame in an `HttpRequest` with a synthetic `uri` and empty `queryParams` as a deliberate **stopgap**.
- All new WS code reads **only `body` and `metadata`** and **never reads `uri`**, so the eventual migration to `RPCRequest` is purely mechanical.
- `WsRemote` signals failure with `ResponseFrame.Error` frames (§3.4) — it already lives in the post-`Status` world and needs no migration.

---

## 5. Configuration model

Transport is selected by the **`type` discriminator**: `HttpEndpoint` (`type = "Endpoint"`) and `WsEndpoint` (`type = "WsEndpoint"`) are distinct kinds at the config interface. `SimpleInterpreter` instantiates the matching endpoint from the decoded type:

- `type = "Endpoint"` (uri `http://` / `https://`) → `HttpRemote`
- `type = "WsEndpoint"` (uri `ws://` / `wss://`) → `WsRemote`

The uri scheme is additionally constrained per kind (`#HttpUri` / `#WsUri`) for validation, but it is **not** the dispatch key — the `type` is. A backend that exposes both transports (the common case) is **one `HttpEndpoint` and one `WsEndpoint`**, composed by a `Switch`:

```toml
[remote.backends]
alchemy-http = { type = "Endpoint",   uri = "https://eth-mainnet.g.alchemy.com/v2/${KEY}" }
alchemy-ws   = { type = "WsEndpoint", uri = "wss://eth-mainnet.g.alchemy.com/v2/${KEY}" }

# Example: upstream WS endpoint does not support JSON-RPC batches natively.
# alchemy-ws = { type = "WsEndpoint", uri = "wss://...", batchCompatible = false }

[remote.backends.router]
type = "Switch"
remotes = [
  { name = "eth_subscribe",   remote = "alchemy-ws" },
  { name = "eth_unsubscribe", remote = "alchemy-ws" },
]
default = { type = "Cache", remote = "alchemy-http", ttl = "30s" }
```

The `Switch` branches route the configured WS-only methods to the WS endpoint; `default` carries everything else to HTTP. Subscription methods go **straight to a `WsRemote`** — no `Failover` on that path (§3.4). The Polaris CUE invariants (§4) then verify that each WS-only method resolves through this `Switch` to a `WsRemote` (I1) and never through `Cached` (I2).

`ParserMode` (Strict/Lenient) applies only to the HTTP path. On WS the routing path scans the frame rather than fully parsing it — only the routing envelope is read, the body is forwarded opaquely — so `ParserMode` is N/A for WS.

### CUE type definitions

**URI scheme scalars and `#WsEndpoint`** — delta for `polaris/components/lobster/remote.cue`:

The existing `#Endpoint` is renamed `#HttpEndpoint` (its `type: "Endpoint"` is unchanged for
backward compatibility); `#WsEndpoint` is a sibling kind with its own `type: "WsEndpoint"`.

```cue
// URI scheme scalars — used to validate each endpoint kind's uri (not for dispatch;
// the `type` discriminator selects the kind).
#WsUri:   =~"^wss?://"
#HttpUri: =~"^https?://"

// #WsEndpoint — WS-transport leaf Remote. A distinct kind from #HttpEndpoint at the
// config interface (`type: "WsEndpoint"`). uri is constrained to #WsUri; HTTP-only
// fields (version, path, parsing) are absent.
// batchCompatible controls batch explosion (§3.6); maxClients caps concurrent
// active subscriptions on the shared connection.
#WsEndpoint: {
	type:               "WsEndpoint"
	name:               string
	uri:                #WsUri
	authToken?:         string
	healthDesc?:        #HealthCheck
	ignoreInvalidCert?: bool
	timeout?:           lobster.#Duration
	batchCompatible?:   bool
	maxClients?:        int & >0
	// Reconnect on transient drops is handled transparently by the mux (§3.4).
}
```

**Frontend and topology types** — delta for `lobster.cue`:

```cue
// #Frontend evolution: an HTTP `httpPath`, a WebSocket `wsPath`, or both.
// At least one of the two must be set — enforced by the interpreter (a structural
// CUE disjunction here does not survive `cue export`).
#Frontend: {
	httpPath?:    string
	wsPath?:      string
	remote:       #Remote
	logRpcError?: lobster.#RpcErrorLog
}

// #TopologyWs: backends accept the evolved #Remote (which includes #WsEndpoint).
#TopologyWs: {
	backends: {[Name=string]: #Remote}
	frontends: {[Name=string]: #Frontend}
}

// #LobsterConfigWs: only change from #LobsterConfig is remote uses #TopologyWs.
// WS shares the HTTP socket — no separate host/port.
#LobsterConfigWs: {
	remote:                #TopologyWs
	host?:                 lobster.#Host
	port?:                 lobster.#Port
	adminHost?:            lobster.#Host
	adminPort?:            lobster.#Port
	log?:                  lobster.#LogLevel
	telemetry?:            lobster.#Telemetry
	telemetryServiceName?: string
	parsing?:              lobster.#ParserMode
	cache?:                lobster.#CacheBudget
}
```

**Reference topology** — the TOML example above expressed in CUE:

```cue
_exampleAlchemyHttp: {lobster.#HttpEndpoint, type: "Endpoint", name: "alchemy-http", uri: "https://eth-mainnet.g.alchemy.com/v2/${KEY}"}

_exampleAlchemyWs: {
	#WsEndpoint
	name:            "alchemy-ws"
	uri:             "wss://eth-mainnet.g.alchemy.com/v2/${KEY}"
	batchCompatible: true
}

_exampleRouter: {
	lobster.#Switch
	type: "Switch"
	remotes: [
		{name: "eth_subscribe", remote: "alchemy-ws"},
		{name: "eth_unsubscribe", remote: "alchemy-ws"},
	]
	default: {
		type:   "Cache"
		remote: "alchemy-http"
		ttl:    "30s"
	}
}
```

---

## 6. Protocol matrix

| Client → Lobster                 | Lobster → Upstream | Allowed | Notes                                                                             |
| -------------------------------- | ------------------ | ------- | --------------------------------------------------------------------------------- |
| HTTP POST (single or batch)      | HTTP               | ✅       | Existing `HttpRemote`, unchanged                                                  |
| WS frame (query)                 | HTTP               | ✅       | Frontend translates frame to `Shape.Single`, routes to `HttpRemote`               |
| WS frame (subscribe/unsubscribe) | WS                 | ✅       | `WsRemote` handles subscribe and unsubscribe; notifications stream back as frames |
| Any query / batch                | WS                 | ❌       | Forbidden — bulk results can't be chunked over WS (Design principle 1)            |

---

## 7. Cross-cutting concerns

### Metrics

WS-specific counters and gauges (produced by the multiplexer):

- `lobster_ws_subscriptions{state=open|closed}` (counter)
- `lobster_ws_active_subscriptions{backend}` (gauge)
- `lobster_ws_drops{reason=slow_consumer|queue_full}` (counter)
- `lobster_ws_reconnects{backend}` (counter)
- `lobster_ws_pending_calls{backend}` (gauge)
- `lobster_ws_frame_rate{direction=in|out, backend}` (histogram or counter)
- `lobster_ws_scan_drops{backend}` (counter) — routing key not found within the scan cap (§3.1)

> **Health check vs the connection cap.** Using a separate temporary WS connection for `CheckJrpc` is cleaner, but under a tight per-key connection cap that extra connection competes for the same budget as the persistent mux. To revisit if the cap proves tight in practice.

### Authentication

`RemoteDesc.Endpoint.authToken` is applied as a header on HTTP; on WS it must be applied during the WebSocket handshake.

### Health check

`HealthCheckActionDesc.CheckJrpc` over WS: open a temporary WS connection, send the test request, await one response by id, close.

```cue
// #HealthCheckAction evolution — adds CheckJrpcWs for WS backends.
// Delta for polaris/components/lobster/health.cue.
#HealthCheckAction:
	lobster.#HealthCheckAction |
	{type: "CheckJrpcWs", request: lobster.#WireRequest}

// #HealthCheck re-declared against the evolved action so #WsEndpoint.healthDesc
// can express CheckJrpcWs. Structurally identical to lobster.#HealthCheck.
#HealthCheck:
	{type: "AlwaysEnabled"} |
	{type: "AlwaysDisabled"} |
	{type: "Periodic", action: #HealthCheckAction, period: lobster.#Duration}
```

