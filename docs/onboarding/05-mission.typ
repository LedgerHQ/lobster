#import "lib.typ": *

= Internship Mission

== Overview

The internship mission is *Refonte de l'architecture software de Lobster*, a comprehensive refactoring of Lobster's software architecture. It decomposes into two complementary objectives: improving performance of the response pipeline, and adding WebSocket protocol support.

== Objective 1: Improve Performance and Resource Management

=== Current State Analysis

Request payloads are lightweight: Lobster extracts `method`, `id`, and `params` from the incoming JSON to feed the topology (`Switch` routing, `Failover` error handling). This parsing cost is negligible.

The performance-sensitive path is the *response pipeline*. Responses can be very large (e.g. full Solana blocks, tens of MB). Today, the response flows through the fs2-data-json token streaming pipeline (`extractObjects` → `repackObjects` → `encode`), which avoids full materialisation but still involves Scala-level token processing: each JSON token is a JVM object flowing through fs2 streams, with all the associated allocation, GC pressure, and context-switching overhead that entails.

=== Challenge

Can we improve the response pipeline by going lower in the stack? The idea is to replace or complement the current HTTP4s Ember + fs2 response path with a *Netty-based pipeline* that processes responses closer to the network layer, reducing per-token JVM overhead.

=== Potential Approaches

+ *Netty pipeline compilation:* translate the `RemoteDesc` topology into a chain of Netty `ChannelHandler`s that perform routing, failover, and response reassembly at the byte-buffer level, bypassing the fs2 token stream entirely for the hot path (see Track A in Research Tracks).

+ *Topology compilation:* statically analyse the `RemoteDesc` tree to determine which pipeline stages are actually required. If no `Failover` node exists, response inspection can be skipped, and raw bytes can be forwarded untouched.

+ *Baseline benchmarking:* measure current memory usage, latency, and GC pressure under realistic traffic to establish a quantitative baseline before optimizing.

== Objective 2: WebSocket Protocol Support

=== Why WebSocket?

Today, Lobster only handles HTTP POST requests carrying JsonRPC payloads. Every interaction is *pull-based*: the consumer (Atlas, A4) must repeatedly poll the node to detect changes. This has concrete costs:

+ *Indexing latency:* Atlas discovers new blocks by polling `eth_blockNumber` at a fixed interval. The indexer can only be as fast as its polling frequency. With WebSocket's `eth_subscribe("newHeads")`, the node *pushes* new block notifications instantly, reducing indexing lag from seconds to milliseconds.

+ *Wasted bandwidth:* most polling requests return "nothing new". On high-traffic chains (Ethereum mainnet, Polygon), this generates significant load on both Lobster and the nodes for no useful data.

+ *Mempool visibility:* pending transactions (`eth_subscribe("newPendingTransactions")`) are only visible via WebSocket subscriptions. Without WebSocket, the only alternative is requesting the _entire_ mempool over HTTP, which is impractical. This data is critical for real-time transaction tracking (Atlas Pending).

+ *Event log streaming:* `eth_subscribe("logs", {filter})` pushes smart contract events in real time. This would enable A4 to detect ERC20 transfers instantly instead of waiting for the indexer to catch up.

Blockchain nodes expose these WebSocket subscription methods:

- #code[eth_subscribe("newHeads")]: new block notifications
- #code[eth_subscribe("newPendingTransactions")]: mempool updates
- #code[eth_subscribe("logs", \{filter\})]: event log streaming

Since Lobster sits between all consumers and all nodes, it is the natural place to add WebSocket support; every service behind Lobster would benefit without any code change on their side.

WebSocket support also unlocks concrete deployment simplifications:

- *Solana:* today, there is an upstream routing layer that dispatches by HTTP method: POST requests go to Lobster, while GET requests (including WebSocket upgrades) go directly to Helius. Adding WebSocket support to Lobster would remove this extra routing layer entirely.
- *Polkadot:* would enable placing a Lobster instance between the Substrate sidecar and the node, bringing topology features (failover, health checks) to the Polkadot stack.

=== Challenge

Lobster needs to proxy WebSocket connections while maintaining its topology features (fallback, failover, health checks). WebSocket proxy semantics differ fundamentally from HTTP:

#block(breakable: false)[
  #table(
    columns: (auto, 1fr, 1fr),
    align: (left, left, left),
    table.header([*Aspect*], [*HTTP*], [*WebSocket*]),
    [Communication], [Request → Response (one-shot)], [Bidirectional, long-lived],
    [Topology decision], [Per-request], [At connection time],
    [Health check failure], [Next request goes elsewhere], [Requires reconnection logic],
  )
]

Two key architectural questions arise:

*Can we route on a per-RPC basis over a long-lived connection?* Today, one HTTP request carries one JsonRPC call (or a batch), so the routing granularity is per-request. A WebSocket connection is a long-lived bidirectional channel that carries _many_ JsonRPC calls over time. The topology decision (which backend?) is currently made once per request. Over WebSocket, could Lobster multiplex a single client connection across multiple backend connections, routing each individual RPC call through the `Switch` topology? This requires decoding every frame, extracting the method, routing it, and correlating the response back. On the response side, two remotes already perform response analysis today: `Switch` (concatenating responses from different method-based routes) and `Failover` (inspecting errors and concatenating successful primary responses with retried secondary responses). These same semantics would need to translate to WebSocket frames.

*Can we make the service more memory-efficient?* WebSocket connections are stateful and long-lived: each open connection holds buffers, subscription state, and a reference to the upstream backend connection. With HTTP, memory is transient (allocated per-request, released on response). With thousands of concurrent WebSocket subscriptions, memory management becomes a first-class concern. The fs2 streaming model helps here: frames can flow as `Stream[IO, WebSocketFrame]` without buffering entire messages. Subscription multiplexing (one upstream connection fanning out to many clients) would be a major optimization: instead of N client connections requiring N backend connections, a shared upstream subscription could serve all clients interested in the same event stream.

=== Connection to A4 Streaming

A4 is developing event streaming capabilities (BalanceUpdate, Operation events). A PubSub-to-WebSocket Bridge design exists (by Christophe Calves). WebSocket-enabled Lobster could feed real-time node data directly into the A4 event pipeline, closing the loop between blockchain events and application-level notifications.

=== Why Not nginx for WebSocket?

The core constraint persists:

- nginx's high-level plugin interface materializes request/response bodies — incompatible with streaming performance goals
- nginx's low-level plugin interface is impractical to develop against
- nginx has *no JsonRPC protocol awareness* — it cannot inspect method names, route by RPC method, or enforce protocol-level invariants

Therefore: the WebSocket proxy must be built in Lobster itself. This is not a deployment concern — it is an architectural one.

== Livrables

#block(breakable: false)[
  #table(
    columns: (auto, 1fr),
    align: (left, left),
    table.header([*Deliverable*], [*Description*]),
    [Rapport de stage], [Written internship report: academic requirement covering objectives, methodology, results, and retrospective.],
    [Confluence documentation], [Architecture decisions, design documents, and technical notes published on the Lobster wiki space.],
    [Code], [Pull requests on the Lobster repository: response pipeline performance improvements and WebSocket protocol support.],
    [Benchmarks], [Quantitative before/after measurements, latency, memory footprint, throughput, under realistic traffic scenarios.],
    [Technical presentation], [Internal presentation to the Backend Blockchain team summarising findings and demonstrating the new capabilities.],
    [Soutenance], [Oral defense slides and presentation for the academic jury.],
  )
]
