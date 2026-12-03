#import "lib.typ": *

= Current Architecture

== Request Flow

#v(0.3em)

#let step(body) = box(
  width: 100%,
  inset: (x: 6pt, y: 4pt),
  radius: 3pt,
  fill: rgb("#f8fafc"),
  stroke: 0.5pt + rgb("#cbd5e1"),
  text(size: 8.5pt, body),
)

#let col-header(colour, label) = rect(
  width: 100%,
  fill: colour,
  radius: (top: 4pt),
  inset: (x: 8pt, y: 4pt),
  align(center, text(size: 8pt, weight: "bold", fill: white, label)),
)

#let col-body(colour, body) = rect(
  width: 100%,
  stroke: (left: 0.7pt + colour, right: 0.7pt + colour, bottom: 0.7pt + colour),
  radius: (bottom: 4pt),
  inset: 8pt,
  body,
)

#let darrow() = align(center, text(size: 10pt, fill: luma(150))[↓])
#let uarrow() = align(center, text(size: 10pt, fill: luma(150))[↑])

#block(breakable: false)[
  #align(center)[
    #block(width: 92%)[
      #grid(
        columns: (1fr, 1fr),
        column-gutter: 16pt,

        stack(dir: ttb, spacing: 0pt,
          col-header(rgb("#3b82f6"))[REQUEST #h(4pt) ↓],
          col-body(rgb("#3b82f6"))[
            #stack(dir: ttb, spacing: 3pt,
              step[HTTP POST (JsonRPC payload)],
              darrow(),
              step[`LobsterServer.branch`],
              darrow(),
              step[Parse `RequestBody`\ #text(size: 7.5pt, fill: luma(100))[(Circe JSON decode)]],
              darrow(),
              step[`Remote.apply`: topology traversal\ #text(size: 7.5pt, fill: luma(100))[Switch → LoadBalancer → Endpoint]],
              darrow(),
              step[`HttpRemote` → Ember Client],
            )
          ],
        ),

        stack(dir: ttb, spacing: 0pt,
          col-header(rgb("#16a34a"))[RESPONSE #h(4pt) ↑],
          col-body(rgb("#16a34a"))[
            #stack(dir: ttb, spacing: 3pt,
              step[HTTP Response (streaming)],
              uarrow(),
              step[`streams.encode`\ #text(size: 7.5pt, fill: luma(100))[(JSON serialize + UTF-8)]],
              uarrow(),
              step[`streams.repackObjects`\ #text(size: 7.5pt, fill: luma(100))[(token reframing)]],
              uarrow(),
              step[`RouteResult.Found(HttpResponse)`],
            )
          ],
        ),
      )

      #v(6pt)

      #rect(
        width: 100%,
        radius: 4pt,
        fill: rgb("#fef3c7"),
        stroke: 1pt + rgb("#f59e0b"),
        inset: (x: 12pt, y: 6pt),
      )[
        #align(center)[
        #text(size: 9pt, weight: "bold", fill: rgb("#92400e"))[Backend Node]
        #h(8pt)
        #text(size: 8pt, fill: rgb("#78350f"))[any blockchain node or RPC provider]
        ]
      ]
    ]
  ]
]

== Tech Stack

#grid(
  columns: (1fr, 1fr),
  column-gutter: 16pt,
  row-gutter: 3pt,
  [- *Scala* 3.8.1 · *sbt* 1.12.2],
  [- *HTTP4s Ember* 0.23.33: HTTP server/client],
  [- *Cats Effect* 3.6.3: effect system],
  [- *fs2* 3.12.2: streaming],
  [- *fs2-data-json-circe* 1.12.0: JSON token streaming],
  [- *Circe* 0.14.15: JSON codec],
  [- *otel4s* 0.16.1: OpenTelemetry],
  [- *Scribe* 3.17.0: logging],
  [- *TOML* (indoorvivants) 0.3.0: config],
)

#block(
  width: 100%,
  inset: 12pt,
  fill: rgb("#fffbeb"),
  stroke: (left: 3pt + rgb("#f59e0b")),
  radius: (right: 4pt),
)[
  #text(weight: "bold", fill: rgb("#92400e"))[⚠ Important]\
  Ember is already NIO-based (built on #code[fs2-io] which uses #code[java.nio]).
  Netty is *not* used by Lobster directly; it only appears as a transitive dependency.
  This is a critical insight for the research tracks.
]

== Core Abstractions

=== The #code[Remote] trait

```scala
trait Remote:
  def apply(req: HttpRequest): IO[RouteResult]
  def healthCheck: IO[Boolean]
  def dependencies: Map[String, Remote] = Map.empty
```

Every node in the topology implements #code[Remote]. It receives an #code[HttpRequest] (containing the parsed JsonRPC body) and returns a #code[RouteResult], either #code[Found] with a response, or #code[NotFound].

=== The #code[RemoteDesc] ADT

Configuration is described as an algebraic data type:

- #code[Ref]: symbolic reference to another named remote (resolved at interpretation time).
- #code[Endpoint]: a single backend URL with health check, auth, and timeout.
- #code[LoadBalancer]: weighted round-robin across remotes.
- #code[FallBack]: primary with fallback on health check failure.
- #code[Failover]: primary with fallback on JsonRPC error in response.
- #code[Switch]: route by JsonRPC method name.
- #code[Rewrite]: rename JsonRPC methods before forwarding.
- #code[Instrumented]: wrap with OpenTelemetry tracing.

=== The #code[SimpleInterpreter]

Compiles #code[RemoteDesc] (high-level config) into #code[Remote] (runtime behaviour). It is a recursive pattern-matching interpreter over the #code[RemoteDesc] ADT, using #code[StateT] over `Resource[IO, _]` for memoization and resource management.

== JSON Streaming Pipeline

The #code[fs2-data-json] pipeline processes responses as a stream of JSON tokens, avoiding full materialisation in memory.

=== Pipeline stages

+ *#code[decode]:* bytes → UTF-8 → JSON tokens → for batch requests (`Shape.Multiple`), strip the top-level array wrapper (JsonRPC supports _batch requests_ where multiple calls are wrapped in a JSON array `[{...}, {...}]`; stripping the array lets Lobster process each call as an individual object from the token stream). For single requests (`Shape.Single`), this step is identity.
+ *#code[patchRPCVersion]:* if the endpoint is configured as V1, patches each response object to add `"jsonrpc": "2.0"` (via #code[fs2-data-json] merge-patch). Identity for V2 endpoints.
+ *#code[extractObjects]:* token stream → #code[LazyResponse] objects (with #code[id], #code[errored] flag, and a token sub-stream).
+ *#code[repackObjects]:* #code[LazyResponse] → token stream.
+ *#code[encode]:* tokens → compact JSON → UTF-8 bytes.

=== Key Design Principle: Never Fully Parse the JSON

#block(
  width: 100%,
  inset: 12pt,
  fill: rgb("#f0fdf4"),
  stroke: (left: 3pt + rgb("#16a34a")),
  radius: (right: 4pt),
)[
  Lobster *never* deserializes the full JSON body into an in-memory object. The JSON is processed as a *stream of tokens*, and only the few elements that Lobster actually needs are read from that stream (e.g.\ `method`, `id`, `error`). The bulk of the payload (especially `params` on requests and `result` on responses) flows through untouched as opaque tokens.

  This is what distinguishes Lobster from a naive proxy that would `Json.parse` → inspect → `Json.serialize`. That approach would allocate the entire payload in memory, which is prohibitive for large responses like full Solana blocks (tens of MB).
]

=== Response streaming: not zero-copy today

Each #code[LazyResponse] carries a *lazy* #code[fs2.Stream] of JSON tokens; the response body is never assembled into a single in-memory object. However, this is *not* zero-copy: incoming bytes are decoded into JVM token objects (`fs2-data-json` tokens), each of which is a heap allocation. A 10 MB response produces a large stream of token objects with associated GC pressure.

Why not just forward raw bytes? Because responses must be *reframed*. When `Switch` dispatches a batch across multiple remotes, the individual responses come back separately and must be reassembled into a single valid JsonRPC response. Similarly, `Failover` must inspect each response for errors and splice in retried results from the secondary. You cannot concatenate raw byte buffers from different remotes and return something correct: the framing (matching `id`s, merging arrays) requires token-level awareness.

#block(
  width: 100%,
  inset: 10pt,
  fill: rgb("#fef3c7"),
  stroke: (left: 3pt + rgb("#f59e0b")),
  radius: (right: 4pt),
)[
  *True zero-copy was the original aspiration* and remains a key optimisation target for the internship. The question is whether, for topologies that _don't_ require response reframing (no `Switch` splitting, no `Failover`), we can bypass the token pipeline entirely and forward raw byte buffers at the Netty level.
]

=== Why is extract/repack always performed on responses?

A natural question: once routing is decided, could we skip `extractObjects` / `repackObjects` and just forward the raw bytes?

*Today, no.* The response pipeline always scans tokens to extract `id` and `errored` because two remotes need to analyse and reassemble responses:

+ *Failover:* inspects each response object's `errored` flag (it has no knowledge of the method). On error, it retries the failed call on the secondary remote, then concatenates the successful responses from the primary with the retried responses from the secondary into a single output stream.
+ *Switch:* splits a batch request by method across different remotes, then concatenates their individual responses back into a single response stream for the client.
+ *Logging:* each response is logged with its `id` and error status.

However, if a given topology contains *no* `Failover` node and logging is not needed at the response level, then extract/repack could theoretically be elided, forwarding raw bytes untouched. This is precisely the kind of optimization that *topology compilation* could enable: statically analyzing the `RemoteDesc` tree to determine which pipeline stages are actually required.
