# WebSocket — Phase 1

**Scope:** One upstream connection for each WebSocket client. No multiplexer, no fan-out.

---

## What ships in phase 1

| Item | Notes |
|------|-------|
| `WsSession` | State of one client connection: the queue of frames to the client, the close frame, and the resources that remotes attach to the connection. The session ends with the client connection and closes its resources. |
| `WsRemote` | Leaf `Remote` for a WebSocket node. For a WebSocket client, it opens one upstream connection on the first request and keeps it in the session. Requests wait for the response with their `id`. Notifications go directly to the client. |
| WS frontend (ingress) | Ember `WebSocketBuilder2[IO]`. One text frame holds one JSON-RPC request or one batch. The answer goes back as one frame. The query parameters of the upgrade request go to `RPCRequest.metadata`. |
| Upstream drop | Lobster closes the client with code `1012` (service restart). Standard clients (ethers, viem, web3.js) connect again and subscribe again. |
| Limits (default parameters, as for `LobsterClient`; not in the config) | 10 000 clients (over the limit: close with `1013`), 64 requests in flight per client, a queue of 1024 frames per client, 10 s for queue space (then close with `1008`), a ping every 30 s. |
| Server pings | Lobster pings each client every 30 s. The pong resets the Ember idle timeout (60 s), so a client that only receives notifications stays connected. |
| HTTP client to a `WsRemote` | A short-lived upstream connection for each request. Methods that end with `subscribe` (this includes `unsubscribe`) are rejected with `-32600`. |
| WS health check (`CheckJrpcWs`) | Opens a WS connection; success means the node is reachable. No message is sent. |
| Metric | `lobster_ws_clients`: number of connected WebSocket clients. |

## Topology

```
WS client  →  WS frontend  →  Switch  →  WsRemote    →  WS upstream   (subscriptions)
                                      →  HttpRemote  →  HTTP upstream (other calls)
```

The upstream subscription ids go to the client without change. The mapping is 1:1, so `eth_unsubscribe` uses the connection that holds the subscription.

`WsRemote` behind a `Failover` or a `LoadBalancer` is not supported. A subscribe and its unsubscribe can go to two different nodes.

## Response frames

`WsRemote` scans each upstream message with the scanner of the HTTP responses (`NonBlockingJsonScanner`, same `id` / `result` / `error` handler as `streams.decode`). The scan reads only the top-level members, and also records a `method` member:

- A `method` member makes the message a notification.
- An `id` with a non-null `result` gives `Header` + `BodyEnd` frames, with the `"id":value` byte range in `IDContext`. `Cached` uses this range to change the id of a cached response.
- An `id` with an `error` or a null `result` gives an `Error` frame.
- An `id` without `result` and `error` gives a Lobster error, as on HTTP.

Lobster does not parse notifications. It sends the bytes of the node to the client.

## Out of scope (phase 2)

- Connection multiplexer — shared upstream socket, id-minting, `awaitingAck` / `subscriptions` indexes, slow-consumer queues per subscription.
- WS-path topology invariants in Polaris CUE (I1/I2/I3).
- Upstream liveness pings. A half-open upstream connection is only found by TCP.

## Acceptance criteria

1. A WS client can `eth_subscribe` through Lobster to a WS upstream and receive notifications.
2. A WS client can send other calls on the same connection, and `Switch` sends them to an `HttpRemote`.
3. `eth_unsubscribe` reaches the upstream connection that holds the subscription.
4. A client has one upstream connection for each `WsRemote`, and the connection closes with the client.
5. An upstream drop closes the client with `1012`.
6. A batch frame gets one array frame. An invalid frame gets a JSON-RPC error, and the connection stays open.
7. A client over `maxClients` is closed with `1013`.
8. An HTTP client can call a `WsRemote`, but cannot subscribe.
9. `CheckJrpcWs` marks a live WS node healthy and an unreachable one unhealthy.
