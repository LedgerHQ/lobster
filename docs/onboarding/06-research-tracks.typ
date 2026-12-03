#import "lib.typ": *

= Technical Investigation Tracks

Four tracks to investigate, ordered from most conservative to most radical. No track has a clear advantage over the others — each involves tradeoffs between rewrite scope, WebSocket completeness, and stack compatibility. Choosing the right approach is itself a key deliverable of the internship. Each track's viability should be assessed through prototyping and benchmarking before committing.

== Track A: Compile Netty Pipelines

=== Concept

Translate the #code[RemoteDesc] high-level topology into low-level Netty #code[ChannelPipeline] configurations. Instead of interpreting the topology at runtime with Cats Effect, generate a static Netty pipeline.

=== Technical Details

Netty's #code[ChannelPipeline] is a chain of #code[ChannelHandler]s processing inbound/outbound events:

- #code[WebSocketServerProtocolHandler] provides native WebSocket frame codec
- #code[HttpObjectAggregator] can selectively buffer or stream
- A custom #code[ChannelHandler] could inspect the JsonRPC method from partial frame content

=== Assessment

#grid(columns: (1fr, 1fr), column-gutter: 1.5em,
  [
    *Pros*
    - Battle-tested, extremely high performance
    - Native WebSocket support
    - Industry standard for high-throughput proxies
  ],
  [
    *Cons*
    - Programming model fundamentally different from Cats Effect / fs2
    - Loses composability and referential transparency
    - Significant rewrite of entire codebase
    - Complex error handling and resource management
    - Callback-based, not effect-based
  ],
)

=== Key Reading

- _Netty in Action_ by Norman Maurer
- #code[io.netty.handler.codec.http.websocketx] package
- #extlink("https://netty.io/wiki/user-guide-for-4.x.html", "Netty 4.x User Guide")

== Track B: NIO Direct

Use `java.nio.channels` directly with `Selector` for non-blocking I/O. Maximum control, but enormous implementation effort — essentially reinventing a network framework. Error-prone (buffer management, partial reads, connection state machines).

#block(
  inset: (left: 10pt, top: 6pt, bottom: 6pt),
  stroke: (left: 2pt + rgb("#dc2626")),
  fill: rgb("#fef2f2"),
)[#text(fill: rgb("#991b1b"), weight: "bold")[Not recommended.] Listed for completeness only — explore if all other tracks fail.]

== Track C: Apache Pekko

=== Concept

Replace HTTP4s with Pekko HTTP (Apache's fork of Akka). Pekko HTTP has native WebSocket support via `Flow[Message, Message, _]`.

=== Technical Details

- #code[pekko-http] WebSocket support models connections as Pekko Streams flows
- #code[pekko-stream] provides backpressured streaming (similar in philosophy to fs2)
- Would require rewriting routing, the #code[Remote] trait, and all HTTP handling

=== Assessment

#grid(columns: (1fr, 1fr), column-gutter: 1.5em,
  [
    *Pros*
    - Native WebSocket support
    - Good streaming model with backpressure
    - Maintained by Apache Foundation
    - Used in production at scale
  ],
  [
    *Cons*
    - Different effect system (Pekko Actors vs Cats Effect IO)
    - Runtime incompatibility: cannot mix Cats Effect and Pekko easily
    - Would require rewriting most of the codebase
    - Loses fs2 / Cats Effect ecosystem (otel4s, scribe-cats, etc.)
  ],
)

=== Key Reading

- #extlink("https://pekko.apache.org/docs/pekko-http/current/", "Pekko HTTP Documentation")
- #extlink("https://pekko.apache.org/docs/pekko/current/stream/", "Pekko Streams Documentation")

== Track D: HTTP4s + fs2 WebSocket #text(fill: rgb("#e67700"), weight: "bold")[(Investigate first)]

=== Concept

Stay within the current stack as much as possible. HTTP4s Ember has WebSocket *server* support (`WebSocketBuilder[IO]`), which covers the client-facing side of the proxy.

=== The Gap: WebSocket Client

#block(
  width: 100%,
  inset: 12pt,
  fill: rgb("#fffbeb"),
  stroke: (left: 3pt + rgb("#f59e0b")),
  radius: (right: 4pt),
)[
  #text(weight: "bold", fill: rgb("#92400e"))[Critical limitation:] Ember does *not* implement a WebSocket client. Lobster is a proxy — it needs to open WebSocket connections *towards backend nodes* too. The server side alone is insufficient.
]

This means Track D requires a *hybrid* approach: Ember for the server side, and a separate WebSocket client library for the upstream connections. Options to investigate:

- *JDK 11+ `java.net.http.WebSocket`* — available in the runtime, no extra dependency. Callback-based API that would need wrapping into `fs2.Stream[IO, WebSocketFrame]`.
- *Netty WebSocket client* — use Netty only for the client side, keeping Ember for the server. Selective adoption rather than full rewrite.
- *Community libraries* — e.g.\ `http4s-jdk-client`, `sttp` WebSocket support, or `fs2-netty`.

=== Server Side (works today)

`WebSocketBuilder[IO]` provides bidirectional streaming via `fs2.Stream[IO, WebSocketFrame]`:

#block(
  fill: luma(245),
  inset: 10pt,
  radius: 4pt,
  width: 100%,
)[
  #set text(font: "JetBrains Mono", size: 8.5pt)
  ```scala
  WebSocketBuilder[IO].build(
    send = outgoing,    // Stream[IO, WebSocketFrame]
    receive = incoming  // Pipe[IO, WebSocketFrame, Unit]
  )
  ```
]

=== Assessment

#grid(columns: (1fr, 1fr), column-gutter: 1.5em,
  [
    *Pros*
    - Server side stays in Cats Effect / fs2 / HTTP4s
    - Preserves all existing HTTP functionality
    - Composable with existing topology logic
    - Full backpressure via fs2
  ],
  [
    *Cons*
    - *No Ember WebSocket client* — upstream side needs a different library
    - Hybrid approach adds integration complexity
    - Client library choice affects backpressure and streaming semantics
  ],
)

=== Investigation Steps

+ Prototype the server side: accept a WebSocket upgrade with `WebSocketBuilder[IO]`
+ Evaluate WebSocket client options: wrap JDK client or Netty client into `fs2.Stream`
+ Bridge server ↔ client: bidirectional frame forwarding with topology routing
+ Benchmark: connection count, message throughput, memory per connection
+ If the hybrid approach proves too complex → escalate to Track A (Netty for both sides)

=== Key Reading

- #extlink("https://http4s.org/v0.23/docs/server-websocket.html", "HTTP4s WebSocket Server Guide")
- #extlink("https://docs.oracle.com/en/java/javase/21/docs/api/java.net.http/java/net/http/WebSocket.html", "JDK 21 WebSocket API")

== Decision Matrix

#block(breakable: false)[
  #table(
    columns: (auto, 1fr, 1fr, 1fr, 1fr),
    align: (left, center, center, center, center),
    stroke: none,
    inset: 8pt,
    fill: (x, y) => if y == 0 { rgb("#f0f4f8") } else if calc.odd(y) { rgb("#f8fafc") } else { none },
    table.header(
      [*Criterion*],
      [*Track A* \ Netty],
      [*Track B* \ NIO],
      [*Track C* \ Pekko],
      [*Track D* \ HTTP4s],
    ),
    table.hline(stroke: 0.5pt + luma(200)),
    [Implementation effort], [High], [Very High], [High], [Low (server) / Medium (client)],
    [WebSocket support], [Native], [Manual], [Native], [Server only; client TBD],
    [Performance ceiling], [Very High], [Maximum], [High], [Good],
    [Stack compatibility], [None], [None], [None], [Full (HTTP), partial (WS)],
    [Risk level], [Medium], [Very High], [Medium], [Medium (client gap)],
    [Rewrite scope], [Full], [Full], [Full], [Additive (server) + hybrid (client)],
  )

  #text(size: 9.5pt, style: "italic", fill: luma(100))[Investigation order to be confirmed with Valentin.]
]
