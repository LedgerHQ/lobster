# WebSocket — Phase 1

**Scope:** Minimal WS end-to-end, no multiplexer, no fan-out.

---

## What ships in phase 1

| Item | Notes |
|------|-------|
| `WsRemote` | New leaf `Remote` backed by a single, non-shared WS connection to the upstream. One connection per incoming client connection — no mux, no id-minting. |
| WS frontend (ingress) | Ember `WebSocketBuilder2[IO]`; one frame = one JSON-RPC object; batches rejected (`-32600`). |
| `batchCompatible` parameter | Config flag on `WsRemote` (see §3.6 of design doc). When `false`, incoming batches are exploded into individual requests sent concurrently; responses reassembled in order. |
| Transparent reconnect on drop | On a transient upstream disconnect, `WsRemote` re-establishes the connection (with backoff) without ending the client stream. If the reconnect budget is exhausted, the stream terminates with a `ResponseFrame.Error`. |
| WS health check (`CheckJrpcWs`) | Periodic health check for `WsRemote` backends: open a temporary WS connection, send the configured test request, await one response by id, close (see §7 of design doc). |

## Only working topology

```
WS client  →  WS frontend  →  WsRemote  →  WS upstream
```

Any other combination involving `WsRemote` is unsupported and returns an error:

- WS frontend → `HttpRemote` for subscription methods: **not supported** (HTTP cannot hold an infinite stream).
- `WsRemote` behind a `Failover`, `Cached`, or `LoadBalancer`: **not supported** — these combinators are not validated against WS paths in phase 1.

The `Switch` pattern (routing subscribe methods to `WsRemote`, everything else to `HttpRemote`) is the intended topology and **is** supported.

## Out of scope (phase 2)

- Connection multiplexer — shared upstream socket, id-minting, `awaitingAck` / `subscriptions` indexes, slow-consumer queues.
- WS-path topology invariants in Polaris CUE (I1/I2/I3).
- WS-specific metrics (`lobster_ws_*`).
- `maxClients` cap.

## Acceptance criteria

1. A WS client can `eth_subscribe` through Lobster to a `wss://` upstream and receive notifications.
2. A WS client can interleave regular query calls (routed by `Switch` to an `HttpRemote`) on the same ingress connection.
3. A JSON-RPC batch frame over WS is rejected with `-32600`.
4. `batchCompatible = false` explodes a batch sent to `WsRemote` and reassembles responses.
5. Closing the client connection closes the upstream WS connection.
6. A transient upstream drop triggers reconnect; the client stream resumes after reconnection.
7. Exhausted reconnect budget ends the client stream with an error frame.
8. `CheckJrpcWs` health check succeeds against a live WS backend and marks the backend healthy.
