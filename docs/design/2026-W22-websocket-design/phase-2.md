# WebSocket — Phase 2

**Scope:** Connection multiplexer — shared upstream socket, id-minting, subscription
sharing, CUE topology evolution.

---

## What ships in phase 2

| Item | Notes |
|------|-------|
| Id minting and correlation (§3.1) | Lobster owns the upstream id namespace: mints a monotonic `UpstreamID` per outgoing request, splices it on the way out, splices the client's original id back on the ack. `awaitingAck` index keyed by `UpstreamID` records at send-time what each request was for — plain call, leader subscribe, or upstream unsubscribe. A response's meaning is decided by the send-side record, never guessed from the ack's shape. |
| Subscription sharing — dedup + fan-out (§3.2) | Dedup key is canonical `(method, params)` (object keys sorted, array order preserved). Three-state lifecycle: **Absent → Pending (leader/followers via `Deferred`) → Active** (upstream `subscriptionId`, refcount, attached-client queues). Fan-out delivers notifications directly to per-client queues without consulting lifecycle primitives. `MapRef.ofShardedImmutableMap` — no single hot `Ref`. |
| Notification routing scan (§3.1 / §3.x) | The shared socket demuxes every inbound notification by `params.subscription`. The **current scanner reads top-level members only and skips `params`** — phase 2 extends it with the `InParamsObject` descent to **read** the `subscription` value: nested-object depth tracking (a `"subscription"` inside `result` is not matched), field order tolerated (`subscription` may follow a large `result`). Routing uses this scan, **never a full `circe` parse** (Design principle 1). Byte-range capture for zero-copy splice is deferred to phase 3. |
| `ClientSubscriptionID` splice | Each attached client receives a Lobster-minted `ClientSubscriptionID` as its subscribe ack result; all forwarded notifications have `params.subscription` spliced to this value. Clients never see the upstream `subscriptionId`. Phase 2 splices by **allocating/copying** the frame per client — zero-copy rope is phase 3. |
| Client unsubscribe (§3.2) | **One authoritative map** `activeSubscriptions: Key → Entry` (Entry owns refcount + `ClientSubscriptionID → Queue`). Routing is a **pure alias** `byUpstreamId: subscriptionId → Key` — carries no Entry state, so it can't drift. `ClientSubscriptionID → Key` is **per-connection** state (the connection needs it for disconnect cleanup anyway), not a second global index; the queue is never copied there. Unsubscribe detaches + returns a **locally synthesised** ack (`{id, result:true}`); upstream `unsubscribe` sent only at refcount → 0. |
| WS method classification (§3.5) | `subscriptionMethods` configured pairs per `WsEndpoint`. A method not listed is never subscription-shaped, however routed — degrades to a plain call, not a silent misclassification. |
| Slow-consumer queues (§2 / §3.2) | Each attached client gets its own bounded queue. Overflow policy: **drop-newest** + `lobster_ws_drops` metric. The router never blocks on a slow client. |
| `maxActiveSubscriptions` + `maxAttachedClients` caps | `maxActiveSubscriptions` refuses creation of a **new distinct** `(method,params)` upstream subscription beyond the cap (attaching to an existing key never counts). `maxAttachedClients` bounds total attached clients (per-client queue count) — the ingress-side OOM bound `maxActiveSubscriptions` does not provide. Both refused with an error frame + `lobster_ws_rejected`. |
| Reconnect with active-key re-issue (§3.4 update) | On reconnect, every **Active** key — not every attached client — is re-subscribed once, getting a new upstream `subscriptionId`. `activeSubscriptions` is re-keyed; attached-client queues keep feeding without interruption. `Pending` keys fail immediately on disconnect (leader failure rule); in-flight **plain calls** in `awaitingAck` are completed with a `ResponseFrame.Error` (cannot be replayed). Notifications emitted during the gap are **not** backfilled. |
| HTTP-ingress batch rejection for subscribe methods (§2) | A JSON-RPC batch over HTTP that contains any method listed in a `subscriptionMethods.subscribe` set is rejected at the frontend with `-32600`. |
| WS-specific metrics (§7) | Full set: `lobster_ws_attachments`, `lobster_ws_active_subscriptions`, `lobster_ws_active_attachments`, `lobster_ws_subscription_coalesced`, `lobster_ws_drops`, `lobster_ws_rejected`, `lobster_ws_reconnects`, `lobster_ws_pending_calls`, `lobster_ws_frame_rate`, `lobster_ws_scan_drops`. |
| CUE model evolution (§4, §5) | **Extends** the phase-1 config surface (base `#WsEndpoint`, `httpPath`/`wsPath` frontend, WS topology wiring all shipped in phase 1) with: `#WsSubscriptionMethod`, and on `#WsEndpoint` the `subscriptionMethods`, `maxActiveSubscriptions`, `maxAttachedClients` fields. Topology invariants I1/I2/I3 in `topology-invariants.cue`; `#WsSubscriptionRemote` membership predicate. |

## Changes from phase 1

Phase 1 `WsRemote` held **one connection per incoming client connection** — no shared
socket, no id-minting. Phase 2 replaces it with the multiplexed design:

- One persistent upstream WS connection per `WsRemote` instance, shared across all
  clients.
- The phase 1 one-to-one proxy is removed; every client goes through the mux.
- Inbound frame handling moves from the phase-1 full `circe.parser.parse` to the
  **routing scan extended to descend into `params`** (§3.x) — a full parse of a
  notification would defeat the WS heap carve-out.
- `subscriptionMethods` is now a required config field on `WsEndpoint` (was absent in
  phase 1).
- Reconnect logic is extended: re-issue active keys, fail in-flight plain calls, not
  just re-open the socket.

The phase 1 WS frontend (Ember ingress, frame contract, batch rejection) is unchanged.

## Acceptance criteria

1. Two clients subscribing to the same `(method, params)` share one upstream
   subscription — only one upstream `eth_subscribe` is sent; both receive identical
   notifications with their own `ClientSubscriptionID` spliced in.
2. A client subscribing while another subscribe ack is in-flight (leader/follower)
   attaches without sending a second upstream subscribe.
3. The last client unsubscribing triggers one upstream `eth_unsubscribe`; a new client
   arriving before the refcount reaches zero keeps the subscription alive.
4. Upstream reconnect re-issues all active keys; attached clients observe a quiet gap,
   not a stream end. An in-flight plain call at drop time completes with an error frame.
5. A slow client's queue overflow drops frames and increments `lobster_ws_drops`;
   other clients on the same key are unaffected.
6. A `maxActiveSubscriptions` breach (a new distinct key beyond the cap) and a
   `maxAttachedClients` breach are each refused with an error frame + `lobster_ws_rejected`;
   an attach to an already-active key under the sub cap is **not** refused.
7. A JSON-RPC batch over HTTP containing a subscribe method is rejected with `-32600`.
8. All `lobster_ws_*` metrics are emitted and match observed behaviour.
9. `cue vet ./...` passes with I1/I2/I3 enforced: a WS-only method resolving to
   `Cached` or `Failover` is caught at vet time.
10. A notification is routed to its shared entry by scanning `params.subscription`
    without a full parse; correctness holds when a `"subscription"` key is nested inside
    `result` and when `subscription` appears after a large `result`.
11. A client `unsubscribe` while refcount > 1 returns a synthesised ack and sends **no**
    upstream frame; the refcount → 0 case sends exactly one upstream `unsubscribe`.

## Out of scope (phase 3)

- Zero-copy per-client splice — capturing `subscriptionRange` byte offsets **during the
  phase-2 routing scan** (the `InParamsObject` descent itself already ships in phase 2
  for routing; phase 3 only adds the offset capture) and building three-segment rope
  views per client instead of copying the frame.
