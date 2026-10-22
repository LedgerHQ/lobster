# WebSocket — Phase 1

**Scope:** One upstream connection for each WebSocket client. No multiplexer, no fan-out.

---

## What ships in phase 1

| Item | Notes |
|------|-------|
| `WsClients` | One per server: admission (`maxWsClients`), the connection metrics, and the creation of sessions. |
| `WsSession` | One per client connection: its `WsOutput` and the resources that remotes attach to it (one upstream socket per `WsRemote`). The session ends with the client connection and closes its resources. |
| `WsOutput` | The frames written to one client: one message at a time, through a synchronous queue, with the pings and the close frame. |
| `WsRemote` | Leaf `Remote` for a WebSocket node. For a WebSocket client, it opens one upstream connection on the first request and keeps it in the session. Requests wait for the response with their `id`. Notifications go directly to the client. |
| WS frontend (ingress) | Ember `WebSocketBuilder2[IO]`. One text message holds one JSON-RPC request; a batch is rejected with `-32600`. The answer goes back as one message. A message with a `method` and no `id` is a JSON-RPC notification: Lobster drops it without an answer, as a node does (for example the `ping` that `@solana/web3.js` sends every 5 s). The query parameters of the upgrade request go to `RPCRequest.metadata`. |
| Upstream drop | Lobster closes the client with code `1012` (service restart). Standard clients (ethers, viem, web3.js) connect again and subscribe again. |
| Limits (default parameters, as for `LobsterClient`; not in the config) | 10 000 clients (over the limit: close with `1013`), 64 requests in flight per client, a ping every 30 s. A client that stops to read is closed by the Ember idle timeout on writes (60 s). |
| Server pings | Lobster pings each client every 30 s. The pong resets the Ember idle timeout (60 s), so a client that only receives notifications stays connected. |
| HTTP client to a `WsRemote` | A short-lived upstream connection for each request. Methods that end with `subscribe` (this includes `unsubscribe`) are rejected with `-32600`. |
| WS health check (`CheckJrpcWs`) | Opens a WS connection; success means the node is reachable. No message is sent. |
| Metric | `lobster_ws_clients` (gauge): connected WebSocket clients, by `user_agent.name`. |
| Metric | `lobster_ws_connection_duration` (histogram, s) and `lobster_ws_connection_notifications` (histogram): recorded when a connection closes, by `user_agent.name` and `close_reason` (`client`, `idle`, `upstream` for 1012, `error` for 1011). |

## Topology

```
WS client  →  WS frontend  →  Switch  →  WsRemote    →  WS upstream   (subscriptions)
                                      →  HttpRemote  →  HTTP upstream (other calls)
```

The upstream subscription ids go to the client without change. The mapping is 1:1, so `eth_unsubscribe` uses the connection that holds the subscription.

The request ids are not sent to the node. Each upstream socket sends its own ids (a counter), and Lobster puts the id of the client back in the response. A late response, after a timeout, has an id that no request waits for, so it is dropped: it cannot reach a later request that reuses the same client id. Two requests of a client can also have the same id.

`WsRemote` behind a `Failover` or a `LoadBalancer` is not supported. A subscribe and its unsubscribe can go to two different nodes.

## Streaming and memory

Lobster never holds a whole message from the node. It streams each message fragment by fragment, from the upstream socket to the client:

- **Notifications.** The reader scans the first fragments until it knows the kind of the message, then forwards each fragment as it arrives. The fragments keep their original bytes.
- **Responses.** The reader gives the fragments to the request with the same `id` through a synchronous channel, as soon as its `result` or `error` starts. They go through the remote chain as `Header`, `Body` and `BodyEnd` frames, as on HTTP, then to the client in fragments of at most 32 KiB.
- **Large string results.** The parser gives a string value only at its closing quote. `streams.decode` therefore emits the `Header` of a response as soon as its `result` starts with a quote, and streams the rest of the string. This also applies to HTTP.
- **Responses from HTTP remotes** go to the client in fragments too.

A slow consumer slows the upstream socket: the reader reads the next fragment only when the current one is consumed. Thus the memory of a client does not grow with the size of a message.

Rules that keep the fragments correct:

- **One message at a time.** Fragments of two messages must not mix (RFC 6455 §5.4). A producer writes its whole message while it holds the write lock of the session. It takes the lock only when its first fragment is ready. Pings and the close frame do not take the lock, because control frames can go between fragments.
- **Order of one socket.** A WebSocket request carries a `written` signal (`Transport.Ws`), completed once its response is written. After the reader gives a response to its request, it waits for this signal (at most the request timeout). A subscription ack thus reaches the client before the first notification.
- **Cut message.** If the node closes the socket in the middle of a message, or sends nothing for the request timeout in the middle of a message, the client is closed with `1012`. If an error cuts a response after its first fragment, the client is closed with `1011`.
- **HTTP batches to a `WsRemote`.** The calls of the batch run at the same time, but each response object stays whole, as in `Switch`. Otherwise an error of one call could go between two fragments of another response.
- **No batches.** A batch can wait on several upstream sockets. If it held the client connection while it waits for one socket, it could block the notification that this socket must write first. Thus a batch over WebSocket is rejected with `-32600`, and every answer is streamed. Batches stay on HTTP.

Limit: the reader must know the `id` of a response before it can route it. If the `id` comes after a large `result` (the field order of Solana), the fragments before the `id` are held until the `id`. Solana sends large results over HTTP, so this case is rare.

## Response frames

`WsRemote` scans the first fragments of each upstream message with the scanner of the HTTP responses (`NonBlockingJsonScanner`, same `id` / `result` / `error` handler as `streams.decode`). The scan reads only the top-level members, also records a `method` member, and stops when the kind is known. A response then goes through `streams.decode`:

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
6. A batch or an invalid message gets a JSON-RPC error, and the connection stays open. A client notification (no `id`) gets no answer.
7. A notification or a response in several fragments reaches the client whole, and another message does not get in between.
8. A subscription ack reaches the client before its first notification.
9. A client over `maxClients` is closed with `1013`.
10. An HTTP client can call a `WsRemote`, but cannot subscribe.
11. `CheckJrpcWs` marks a live WS node healthy and an unreachable one unhealthy.
