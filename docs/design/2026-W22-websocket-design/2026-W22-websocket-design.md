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
- **Backend (egress / `WsRemote`)** — id correlation and minting, subscription sharing (dedup + fan-out) across clients, per-subscription lifecycle, reconnection strategy, and method classification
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

> **Scope:** Lobster is **chain-agnostic**. Which methods reach a `WsRemote` at all is **declared in the topology config** (a `Switch`, §5); which of those are subscribe/unsubscribe pairs eligible for sharing is a separate, equally config-driven declaration (`subscriptionMethods`, §3.5, §5) — neither is hardcoded in the core. The Ethereum method names (`eth_subscribe`, `eth_unsubscribe`, `eth_subscription`) used throughout this document are **examples**. The notification routing key (`params.subscription`) is the JSON-RPC pub/sub convention shared across chains, not Ethereum-specific.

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

### 3. One persistent upstream WS connection per backend, with shared, deduplicated subscriptions

**Connection multiplexing is mandatory, not an optimisation.** The concurrent distinct subscription cardinality is effectively unbounded; providers, meanwhile, **cap concurrent WS connections** per API key. By the pigeonhole principle, many subscriptions **must** share one connection. One-connection-per-subscription cannot scale under the cap; multiplexing the connection is forced. The cost it imposes — scanning each frame for its routing key — is accepted (see §3.1).

**Identical client subscriptions share one upstream subscription.** Two clients subscribing to the same `(method, params)` — e.g. both `newHeads` — attach to the **same** upstream subscription instead of each minting their own: Lobster tracks a refcount per distinct `(method, params)` key and fans notifications out to every attached client. This is the same connection-count argument taken one level further: providers cap not just connections but often the **active-subscription count per connection** too, and a popular topic (every client wants `newHeads`) would otherwise burn through that budget once per client for no benefit — the upstream doesn't care how many Lobster clients want to hear about the next block, it only ever needs to be told once.

> **Prior art.** [`emeraldpay/dshackle`](https://github.com/emeraldpay/dshackle) solves the same problem by giving up genericity: it hardcodes a handful of known topics (`newHeads`, `logs`, `syncing`) and backs each with an internal `tokio::broadcast` shared across clients — sharing is free, a property of the primitive, not bookkeeping it has to get right. Lobster keeps genericity (**any** `(method, params)` the operator configures, not a fixed hardcoded set) but borrows the same idea for the *lifecycle*: one shared entry per distinct key, refcounted, fanned out to every attached client — see §3.2.

Three topologies were considered:

| Strategy                                                                        | Pros                                                                                                     | Cons                                                                                                            | Verdict    |
| -------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- | ---------- |
| One connection per backend, multiplexed, subscriptions shared per `(method, params)` | Minimal upstream connection *and* subscription count; stays under both the connection and per-key subscription caps | Needs id-correlation, per-key refcounting, and leader/follower coalescing for concurrent first-subscribers (§3.2); head-of-line within one socket | **Chosen** |
| One connection per Lobster client (tunnel)                                      | No demux logic                                                                                             | Multiplies upstream connections by client count; blows provider connection caps                                   | Rejected   |
| One connection per subscription                                                 | No demux within a socket                                                                                   | **Connection explosion** — providers cap concurrent WS connections per API key; thousands of long-lived subscriptions blow it instantly | Rejected   |

The deciding factor is the **provider-side connection *and* subscription cap** — sharing one connection, and one subscription per distinct `(method, params)`, across many clients is a correctness requirement, not an optimisation. Head-of-line blocking on the single socket is the residual downside, small because WS carries per-notification payloads, not bulk query results. If HoL ever bites, the lever is a **bounded pool of multiplexed connections per backend** — still multiplexed (the cap forbids per-subscription sockets), just sharded for isolation. Out of scope for v1.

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

A JSON-RPC batch over HTTP that mixes regular queries with a subscribe method is rejected at the frontend with `-32600`. The reasoning: an HTTP response cannot carry an infinite stream as one element of a JSON array. The check is a membership test against the `subscribe` side of every configured `subscriptionMethods` pair (§3.5, §5) — the precise set of methods that open an infinite stream, not the coarser set of methods a `Switch` merely routes to a `WsRemote`.

### Response drain

A WS connection produces a single merged response stream per client. A slow client must **not** propagate backpressure to the shared upstream socket — that would head-of-line-block every other subscription on the same connection. Instead each attached client has its own bounded queue with a **drop-newest** policy and a metric (§3.2).

---

## 3. Egress (backend WS) — the `WsRemote` endpoint

`WsRemote` is the new endpoint `Remote` that holds **one persistent multiplexed WS connection** to a backend node. It speaks the full `Remote` interface, so it composes with every existing combinator.

**Demultiplexing inbound frames is structural** (§3.1): a response is recognised by its `id`, a notification by `params.subscription` — no method name is consulted. **Classifying an outbound request is not**: whether a request is the start of a shared subscription, an attach to an existing one, or its teardown is decided by comparing its `method` against the backend's configured `subscriptionMethods` pairs (§3.5) — *before* it is sent, never by inspecting the shape of what comes back. This is the one piece of method-level knowledge `WsRemote` needs, and it is entirely config-driven: a method not listed in `subscriptionMethods` is never treated as a subscribe or unsubscribe, however it is routed.

Batches never reach a `WsRemote` — they stay on HTTP (Design principle 1). If a `Shape.Multiple` body ever arrives (topology misconfiguration), it is rejected with a JSON-RPC error.

### 3.1 Id correlation

The upstream WS connection interleaves three frame types: **method responses**, **subscription notifications**, and server pings. The router tells them apart by **structure**, not by method name:

- a frame with a **top-level `id`** (and no `params.subscription`) is a **response** to a pending call — a plain call's ack, or the ack for a subscribe/unsubscribe that Lobster itself issued (§3.2);
- a frame with **no top-level `id`** but a **`params.subscription`** field is a **notification** (the JSON-RPC pub/sub convention);
- pings/pongs are framing-level.

**Request ids are minted by Lobster, not proxied.** The connection is *shared* across all clients, so the `id` a client puts in its frame is **not** unique on the socket — two clients can each send `id:1`. Lobster therefore owns the upstream id namespace: it mints a fresh monotonic `UpstreamID` per outgoing request, **splices** it into the frame's `id` on the way out, and **splices the client's original id back** into the ack on the way in.

**A response's meaning is decided by what Lobster sent, never guessed from what comes back.** The `awaitingAck` index (keyed by `UpstreamID`) records, at send time, *why* the request was sent — a plain call for one client, the leader subscribe for a fresh `(method, params)` key, or an unsubscribe Lobster issued on refcount-to-zero (§3.2). Two acks with the identical shape `{id, result: <string>}` are told apart because the entry that minted their `UpstreamID` already says which is which — not by inspecting whether `result` looks like a subscription id. This is what §3.5 means by "classification is config-driven, not guessed."

**Clients never see the upstream's `subscriptionId`.** A subscription can be shared by many clients (§3.2), so the server-assigned `subscriptionId` is purely internal bookkeeping: it identifies *which shared entry* a notification belongs to, keyed in `activeSubscriptions`. Each *attached client* instead gets its own Lobster-minted `ClientSubscriptionID`, returned as the `result` of its subscribe ack and spliced into `params.subscription` on every notification forwarded to it. Fan-out to N attached clients means N splices of the same notification, not N upstream subscriptions.

> **Diagram note.** `ws-mux-call-flow.png` below predates subscription sharing — it shows the upstream `subscriptionId` forwarded raw to clients, and the ack-classified-by-guessing behaviour §3.5 replaces. It still documents the *request-id* minting/splice mechanics accurately, but needs a redraw to cover leader/follower coalescing and the `ClientSubscriptionID` splice (§3.2).

![Mux WS — id minté + splice, routage structurel, migration awaitingAck → subscriptions](ws-mux-call-flow.png)

**Routing-scan cost.** Finding the routing key costs `O(byte position of the key)`. JSON field order is not guaranteed, so the pathological case (key after a large `result`) degrades to scanning the whole frame. A **scan cap** bounds the CPU: if the routing key is not found within `N` KB, drop the frame and increment `lobster_ws_scan_drops` rather than scan an arbitrarily large body.

### 3.2 Subscription sharing (dedup + fan-out) and lifecycle

**Dedup key.** A subscribe request is keyed by its **canonical `(method, params)`**: the method name plus `params` re-serialized with object keys sorted (array element order is preserved — JSON-RPC positional params are order-sensitive by definition, so it is never reordered). Two clients sending byte-different but structurally identical subscribe requests resolve to the same key.

**A key is in one of three states:**

1. **Absent** — no client is subscribed to this key.
2. **Pending (leader / followers)** — the first client's subscribe (the *leader*) was sent upstream and is awaiting its ack, held in `awaitingAck` behind a `Deferred`. Any further client subscribing to the *same* key while the ack is outstanding becomes a *follower*: it registers on that same `Deferred` instead of sending its own upstream subscribe. Because completing a `Deferred` wakes every fiber awaiting it, the leader's ack (or failure) resolves every follower queued up alongside it — no separate fan-out mechanism is needed for this transient window.
3. **Active** — the ack landed: `activeSubscriptions[key]` holds the real upstream `subscriptionId`, a refcount, and the set of attached clients' queues. A client subscribing to an **active** key attaches directly, with no upstream call at all.

**Notification fan-out is independent of the lifecycle state machine.** When a notification frame arrives from upstream, neither the `Ref` nor any `Deferred` is consulted — they are lifecycle primitives, not the notification path. `Ref` is only read or modified on subscribe/unsubscribe lifecycle events (attach, detach, ack receipt). `Deferred` is a one-shot used solely during the `Pending → Active` transition: it completes once, carries the ack outcome to every waiting follower, and is then unreachable. A notification in the `Active` state goes directly to the attached-client queues: look up `activeSubscriptions[upstreamSubId]` → for each attached client, enqueue the frame with the client's own `ClientSubscriptionID` spliced into `params.subscription` (§3.1). No state is mutated; no fiber is woken via a concurrency primitive.

**Leader failure resets the key, it never strands it.** If the upstream ack is an error (the node rejects the subscribe) or the connection drops before any ack arrives, two independent lock-free updates run in sequence — not one transaction spanning both structures, which cats-effect has no primitive for. First the pending map entry for `key` is removed with a single `Ref` update; this alone is what re-arms the key as **Absent**. Then the leader's `Deferred` is completed with the failure, waking every follower that already holds a reference to it. Removing the map entry first means a brand-new arrival never contends on, or even inspects, the dying entry — it just observes `Absent` and becomes a fresh leader immediately; followers don't need the map at all to get their answer, since they hold the `Deferred` directly and are resolved regardless of what has since happened to the map entry. Nothing needs to remember the failed attempt: a `Pending` key never produced an upstream `subscriptionId`, and no client ever received a notification from it, so there is no state to unwind.

In every case the attaching client mints its own `ClientSubscriptionID` (§3.1) and is added to the key's attached-client set once resolved.

**Nothing is subscribed at startup, or on connection-open.** `subscriptionMethods` (§3.5) only declares which `(subscribe, unsubscribe)` pairs are *recognised* — it names no `params`, and creates no entry. Every key starts `Absent`; the first client to ask for it is what moves it to `Pending` and triggers the actual upstream subscribe. This holds across reconnects too (§3.4 re-issues only the keys that were already `Active`, never the full configured set). Contrast with `dshackle`'s `newHeads`, which it subscribes to as soon as it connects to the upstream, independently of any client (§3, prior art) — a property of hardcoding one topic per chain that Lobster's generic, config-driven pairs deliberately don't reproduce.

**Attach and detach share one atomic step**, so "did the refcount reach zero" and "is the entry still in the map" are never observed as two separate facts:

- **Attach** (new subscribe, or a follower/late joiner on a pending/active key): refcount += 1.
- **Detach** (explicit client `unsubscribe`, or stream release on disconnect): refcount -= 1 under the same `Ref` update that checks the result. Above zero, nothing else happens — the other attached clients are undisturbed. At **zero**, the entry is removed from `activeSubscriptions` in that same step, and Lobster mints a fresh `UpstreamID` and sends the configured `unsubscribe` method (§3.5) upstream with the real `subscriptionId` as its param.

**No `Draining` state is needed for the attach-during-teardown race.** A new attach to a key whose refcount is heading to zero either (a) lands *before* the decrement — it increments the count that was about to reach zero, so it never does, and no upstream unsubscribe is ever sent; or (b) lands *after* the entry was already removed — indistinguishable from a fresh subscribe on an absent key, at the cost of one extra round trip re-subscribing upstream. Both are correct; neither leaks an entry or needs a revival path.

**No blocking lock anywhere in this state machine.** `Ref` and `Deferred` are both lock-free: a losing `Ref.modify` just retries its pure function against the new value (a CAS retry loop, not a mutex wait queue), and a `get` on an incomplete `Deferred` suspends only the fiber — a callback registration, not a blocked OS thread. Two disciplines keep this fast under load rather than merely non-blocking: **(1)** the per-key map is sharded (`MapRef.ofShardedImmutableMap`, not one bare `Ref` wrapping a single `Map`), so a hot key's retries never force an unrelated key's attach/detach to retry too — one global `Ref[F, Map[Key, State]]` would funnel every key through the same CAS loop; **(2)** upstream I/O — sending the subscribe/unsubscribe frame — never happens *inside* the atomic update function, only the pure state transition (refcount arithmetic, map insert/remove) does. The frame is sent after the update commits, once the outcome (leader vs follower, zero vs non-zero) is already decided.

**Slow-consumer policy is per attached client, not per key.** Each attached client owns its own bounded queue. On overflow the policy is **drop-newest + metric** (`lobster_ws_drops`) — *not* blocking, because the router is the single reader of the shared socket, and blocking on one slow client would head-of-line-block every other client, including co-subscribers sharing the *same* key. One slow attached client never affects the others. Unbounded queues are not allowed (OOM risk under notification storms).

### 3.x Zero-copy fan-out and `NonBlockingJsonScanner` extension

**Problem.** Fan-out to N attached clients requires splicing each client's `ClientSubscriptionID` into `params.subscription` (§3.1). A naïve implementation allocates and copies the full frame N times — once per client. Under high notification rates (e.g. a popular `newHeads` with many attached clients), this is N × frame-size bytes of allocation per notification.

**Approach.** The splice is a single contiguous in-place replacement: the upstream subscription id is a string value at a known byte range `[spliceFrom, spliceTo)` within the frame. Per-client spliced view:

```
frame[0 .. spliceFrom) ++ clientSubId_bytes ++ frame[spliceTo .. end)
```

If `frame` is a `ByteVector` (or an `fs2.Chunk` backed by a shared array), all three segments are O(1) views over the original backing bytes — no copy. Each per-client representation is a three-segment rope; only the `clientSubId_bytes` segment differs between clients. The original frame is never mutated.

**Scanner extension required.** The routing scan (§3.1) already traverses the frame once to find the `params.subscription` routing key. To capture the splice offsets in the same pass — no second scan — `NonBlockingJsonScanner` must be extended:

- **`Acc` gains `subscriptionRange: Option[(Int, Int)]`** — the `[from, to)` byte range of the `params.subscription` value (the upstream id string), relative to the start of the frame chunk.
- **A new `InParamsObject` state** is entered when `previousKey == "params"` on `START_OBJECT_IN_OBJECT_HAS_PREV_KEY` instead of immediately going to `InObjectSkipping`. In `InParamsObject`, the scanner listens for the `"subscription"` key and, on the following scalar value, records its byte range in `subscriptionRange`, then resumes skipping the rest of `params`.
- **No second scan.** The routing-key lookup (§3.1) and the splice-offset capture are the same single pass.

The WS mux receives a `CutResult.Done` with `acc.subscriptionRange` populated (for notification frames) and constructs the per-client views without touching the original backing array. For non-notification frames (`subscriptionRange` is `None`), the frame is forwarded as-is to the single awaiting client.

### 3.3 Batch handling on a WS upstream

HTTP batches stay on HTTP (Design principle 1); WS ingress is one object per frame (§2); HTTP-ingress batches containing a subscribe method are rejected at the frontend (§2). A `WsRemote` receiving a `RPCRequest.Batch` rejects it with a JSON-RPC error (`-32600`).

### 3.4 Reconnection on failure (no cross-provider failover)

**A live subscription cannot be failed over to another provider.** Failover only makes sense for a request that can be *replayed* — a subscription is a continuous stream tied to one connection, and a secondary would mint a different `subscriptionId` and start a fresh stream with a gap. So there is **no `WsFailover`**, and the generic `Failover` is not placed on a WS subscription path. The only resilience mechanism for subscriptions is **reconnection to the same backend.**

#### Transparent reconnect — within one `WsRemote` (mux-level)

A transient drop (network blip, server restart) is absorbed by the mux without the stream ending:

1. The multiplexer enters a `Reconnecting` state.
2. Any key still `Pending` when the drop happens fails immediately, per the leader-failure rule (§3.2): its `Deferred` completes with the disconnect error, resetting the key to `Absent`. There is nothing to preserve — a `Pending` key has no upstream `subscriptionId` yet and no client has received a notification from it, so it gets no special treatment across the gap.
3. **Active** subscription streams stay alive — downstream subscribers observe a quiet gap, not a stream end.
4. A new WS connection to the **same** backend is established (with backoff).
5. Every **active key** — not every attached client — is re-issued as a subscribe, once, getting a new upstream `subscriptionId`. The mux re-keys `activeSubscriptions[key]` onto the new id and keeps feeding every attached client's existing queue from it. Notifications resume.

#### Permanent failure

When the mux **gives up** (reconnect budget exhausted), every attached client of every affected key has its stream completed with a final `ResponseFrame.Error`. Each client sees its subscription end with an error and is responsible for re-subscribing.

> **No id-stability limitation.** Because clients are handed a Lobster-minted `ClientSubscriptionID` rather than the raw upstream `subscriptionId` (§3.1), a transparent reconnect getting a **new** upstream id is invisible to clients — the id they observe in `params.subscription` never changes, reconnect or not, since it is always the mux's own splice rather than a pass-through of whatever the upstream just assigned. This was a known limitation of raw 1:1 proxying; subscription sharing removes it as a side effect, not a separate feature.

### 3.5 WS method classification (configured pairs, never guessed)

Lobster is chain-agnostic. The WS surface is **configuration**, not hardcoded chain knowledge — and, since subscription sharing (§3.2), not a naming *convention* inferred from a method's spelling either:

- **Subscribe/unsubscribe pairs are declared explicitly**, per `WsEndpoint`, as `subscriptionMethods: [{subscribe, unsubscribe}, ...]` (§5). A method is a leader/attach candidate **only** if it matches some pair's `subscribe`; the paired `unsubscribe` is exactly what Lobster sends upstream on refcount-to-zero (§3.2) — never derived by a string transform (`"subscribe" → "unsubscribe"`), never guessed from the shape of an ack.
- The `Switch` (§5, topology-level) still does coarse routing by method name — it decides *which* `Remote` (`WsRemote` vs `HttpRemote`) sees a given method, exactly as before subscription sharing existed. `subscriptionMethods` is a separate, finer-grained piece of config consulted only inside `WsRemote`: the `Switch` gets a request there; `subscriptionMethods` then decides whether it starts or attaches to a shared subscription, tears one down, or is just a plain call.
- **Notifications** carry the routing key at `params.subscription` — the JSON-RPC pub/sub convention shared across chains. The router recognises a notification **structurally** (no top-level `id`, a `params.subscription` present), so the notification method name is never consulted.
- **All regular query methods** are routed to `HttpRemote` by topology choice — for performance, not because WS cannot serve them.

**A method absent from `subscriptionMethods` is never subscription-shaped, however it is routed.** If a `Switch` misconfiguration sends such a method to `WsRemote` anyway, `WsRemote` treats it as an ordinary plain call on the shared connection — the same `awaitingAck` path as any other request, its ack forwarded verbatim to the single client that sent it. No phantom subscription entry is created, no fan-out happens, no upstream unsubscribe is ever attempted for it: an incomplete config degrades to "behaves like a plain call," never to "silently misclassified as a subscription."

Porting to another chain = supply a different `subscriptionMethods` value. The scanner and routing stay unchanged.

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

Transport is selected by the **`type` discriminator**: `HttpEndpoint` (`type = "HttpEndpoint"`) and `WsEndpoint` (`type = "WsEndpoint"`) are distinct kinds at the config interface. `SimpleInterpreter` instantiates the matching endpoint from the decoded type:

- `type = "HttpEndpoint"` (uri `http://` / `https://`) → `HttpRemote`
- `type = "WsEndpoint"` (uri `ws://` / `wss://`) → `WsRemote`

The uri scheme is additionally constrained per kind (`#HttpUri` / `#WsUri`) for validation, but it is **not** the dispatch key — the `type` is. A backend that exposes both transports (the common case) is **one `HttpEndpoint` and one `WsEndpoint`**, composed by a `Switch`:

```toml
[remote.backends]
alchemy-http = { type = "HttpEndpoint", uri = "https://eth-mainnet.g.alchemy.com/v2/${KEY}" }
alchemy-ws   = { type = "WsEndpoint", uri = "wss://eth-mainnet.g.alchemy.com/v2/${KEY}", subscriptionMethods = [
  { subscribe = "eth_subscribe", unsubscribe = "eth_unsubscribe" },
] }

[remote.backends.router]
type = "Switch"
remotes = [
  { name = "eth_subscribe",   remote = "alchemy-ws" },
  { name = "eth_unsubscribe", remote = "alchemy-ws" },
]
default = { type = "Cache", remote = "alchemy-http", ttl = "30s" }
```

The `Switch` branches route the configured WS-only methods to the WS endpoint; `default` carries everything else to HTTP. Subscription methods go **straight to a `WsRemote`** — no `Failover` on that path (§3.4). The Polaris CUE invariants (§4) then verify that each WS-only method resolves through this `Switch` to a `WsRemote` (I1) and never through `Cached` (I2).

`remotes` (the `Switch`) and `subscriptionMethods` (the `WsEndpoint`) are **independent config surfaces**, not one derived from the other: the former decides which `Remote` sees a method at all; the latter, consulted only once a request has already reached `alchemy-ws`, decides whether that method starts/attaches a shared subscription, tears one down, or is just a plain call (§3.5). Listing a method in `remotes` without a matching pair in `subscriptionMethods` is not an error — it is simply served as a plain call over the shared connection.

`ParserMode` (Strict/Lenient) applies only to the HTTP path. On WS the routing path scans the frame rather than fully parsing it — only the routing envelope is read, the body is forwarded opaquely — so `ParserMode` is N/A for WS.

### CUE type definitions

**URI scheme scalars and `#WsEndpoint`** — delta for `polaris/components/lobster/remote.cue`:

The existing `#Endpoint` is renamed `#HttpEndpoint` with discriminator `type: "HttpEndpoint"`;
`#WsEndpoint` is a sibling kind with its own `type: "WsEndpoint"`.

```cue
// URI scheme scalars — used to validate each endpoint kind's uri (not for dispatch;
// the `type` discriminator selects the kind).
#WsUri:   =~"^wss?://"
#HttpUri: =~"^https?://"

// #WsSubscriptionMethod — one subscribe/unsubscribe method pair a WsEndpoint
// serves. Declaring the pair explicitly is what lets the mux classify an
// outbound request (leader subscribe vs its teardown) without guessing from
// an ack's shape, and send the right upstream unsubscribe without deriving it
// by string convention (§3.5). A method not listed here is never treated as
// subscription-shaped by this backend, however it is routed.
#WsSubscriptionMethod: {
	subscribe:   string
	unsubscribe: string
}

// #WsEndpoint — WS-transport leaf Remote. A distinct kind from #HttpEndpoint at the
// config interface (`type: "WsEndpoint"`). uri is constrained to #WsUri; HTTP-only
// fields (version, path, parsing) are absent.
// maxActiveSubscriptions caps concurrent *distinct* (method, params) upstream
// subscriptions on the shared connection — not attached clients, which can
// outnumber it arbitrarily once they share entries (§3.2).
#WsEndpoint: {
	type:               "WsEndpoint"
	name:               string
	uri:                #WsUri
	authToken?:         string
	healthDesc?:        #HealthCheck
	ignoreInvalidCert?: bool
	timeout?:           lobster.#Duration
	subscriptionMethods: [#WsSubscriptionMethod, ...#WsSubscriptionMethod]
	maxActiveSubscriptions?: int & >0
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
_exampleAlchemyHttp: {lobster.#HttpEndpoint, type: "HttpEndpoint", name: "alchemy-http", uri: "https://eth-mainnet.g.alchemy.com/v2/${KEY}"}

_exampleAlchemyWs: {
	#WsEndpoint
	name: "alchemy-ws"
	uri:  "wss://eth-mainnet.g.alchemy.com/v2/${KEY}"
	subscriptionMethods: [
		{subscribe: "eth_subscribe", unsubscribe: "eth_unsubscribe"},
	]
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

- `lobster_ws_attachments{state=open|closed}` (counter) — per-*client* attach/detach; renamed from `lobster_ws_subscriptions` since a client attaching no longer implies a new upstream subscription
- `lobster_ws_active_subscriptions{backend}` (gauge) — distinct `(method, params)` keys with a live upstream subscription; this is what counts against the provider's per-connection subscription cap, not the client count
- `lobster_ws_active_attachments{backend}` (gauge) — total attached clients across all active keys; can exceed `lobster_ws_active_subscriptions` arbitrarily once sharing kicks in
- `lobster_ws_subscription_coalesced{backend}` (counter) — a client subscribe attached to an existing or pending key instead of minting a new upstream subscription (§3.2); the direct measure of what sharing is saving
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

