# WebSocket — Phase 3

**Scope:** Zero-copy fan-out — `NonBlockingJsonScanner` extension, single-pass splice
offset capture, per-client rope views.

---

## What ships in phase 3

| Item | Notes |
|------|-------|
| `Acc.subscriptionRange` capture (§3.x) | Phase 2 already descends into `params` (the `InParamsObject` state) to **read** `params.subscription` for routing. Phase 3 adds `Acc.subscriptionRange: Option[(Int, Int)]` — the `[from, to)` byte range of that value relative to the start of the frame chunk — captured in the *same* descent. No new scanner state, no new traversal. The nested-object depth tracking and field-order tolerance (a `"subscription"` inside `result`; `subscription` after a large `result`) are already correct from phase 2 and must hold for the range too. |
| Single-pass scan (§3.x) | Routing-key lookup (§3.1) and splice-offset capture are the **same traversal** — `CutResult.Done` carries `acc.subscriptionRange` populated. No second scan of the frame. |
| Zero-copy per-client splice (§3.x) | A notification frame is never copied N times for N attached clients. Each per-client view is a **three-segment rope**: `frame[0..spliceFrom)` ++ `clientSubId_bytes` ++ `frame[spliceTo..end)`, O(1) views over the frame's single materialised `ByteVector`; only `clientSubId_bytes` differs per client, and the original frame is never mutated. "Zero-copy" = no *per-client* copy: a WS text frame is materialised `String → bytes` **once** up front (the scanner is byte-based), then N−1 copies are saved. |
| Non-notification pass-through | A frame is a plain-call response when `subscriptionRange` is `None` **and a top-level `id` is present** — forwarded (id spliced back) to the single awaiting client, no rope, no allocation change. `None` + **no** `id` is an unroutable notification (subscription beyond the scan cap) and is dropped with `lobster_ws_scan_drops`, not forwarded. |

## Changes from phase 2

Phase 2 already routes notifications via the `InParamsObject` scan, but splices
`ClientSubscriptionID` by **allocating and copying** the full frame for each attached
client. Phase 3 keeps that same scan and adds `subscriptionRange` capture to it, then
replaces the per-client copy with the rope approach: the offsets are captured during the
routing scan that already runs, and per-client views are constructed with no additional
allocation beyond the tiny `clientSubId_bytes` segment.

Behaviour is unchanged — clients still observe a fully formed notification with their
own `ClientSubscriptionID` in `params.subscription`. The change is purely internal to
the mux's fan-out path. It touches only the *range capture + rope construction*; the
scanner's descent into `params` and its routing behaviour are untouched from phase 2.

## Acceptance criteria

1. Fan-out of a notification to N attached clients allocates no per-client copy of the
   frame body — only N `clientSubId_bytes` segments, over the frame's single up-front
   materialisation.
2. The routing scan runs exactly once per inbound frame; `subscriptionRange` is
   populated in the same pass (no second traversal beyond phase 2's routing scan).
3. A `None`-`subscriptionRange` frame **with** a top-level `id` is forwarded as a
   plain-call response; a `None` frame **without** an `id` is dropped
   (`lobster_ws_scan_drops`), not forwarded.
4. Correctness: clients continue to receive notifications with their own
   `ClientSubscriptionID` spliced correctly at `params.subscription`, indistinguishable
   from the phase 2 output — including when `subscription` follows a large `result` and
   when a `"subscription"` key is nested inside `result`.
5. `lobster_ws_scan_drops` still fires when the routing key is not found within the
   scan cap.

## Out of scope (future phases)

- RPC-first migration — remove `HttpRequest` from the `Remote` algebra; introduce
  `RPCRequest` with `Metadata`; rename `QueryParamSwitch` to `MetadataSwitch`; fold
  `HttpResponse.status` into `ResponseFrame` (§4, "RPC-first direction").
- Bounded connection pool per backend — sharded pool of multiplexed sockets to mitigate
  head-of-line blocking on a single connection under very high notification rates (§3,
  footnote).
