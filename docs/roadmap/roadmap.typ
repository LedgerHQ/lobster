// ─── Document metadata ──────────────────────────────────────────────
#set document(
  title: "Roadmap — Lobster Architecture Refactoring",
  author: "Cyril DESCHAMPS",
)

// ─── Page layout ─────────────────────────────────────────────────────
#set page(
  paper: "a4",
  margin: (top: 2cm, bottom: 2cm, left: 2cm, right: 2cm),
  header: [
    #set text(size: 8pt, fill: luma(120))
    #grid(columns: (1fr, 1fr),
      [Roadmap — Lobster Architecture Refactoring],
      align(right)[Backend Engineering · Cloud Wallet · Blockchain]
    )
    #line(length: 100%, stroke: 0.5pt + luma(200))
  ],
  footer: [
    #set text(size: 8pt, fill: luma(120))
    #line(length: 100%, stroke: 0.5pt + luma(200))
    #grid(columns: (1fr, 1fr),
      [Ledger — Confidential],
      align(right)[Page #context counter(page).display()]
    )
  ],
)

// ─── Typography ──────────────────────────────────────────────────────
#set text(font: "New Computer Modern", size: 10.8pt)
#set par(justify: false, leading: 0.76em)
#set heading(numbering: none)
#set table(inset: 7pt)
#set list(spacing: 0.8em)
#set enum(spacing: 0.8em)

// ─── Heading styles ─────────────────────────────────────────────────
#show heading.where(level: 1): it => {
  pagebreak(weak: true)
  v(0.8em)
  block(
    sticky: true,
    width: 100%,
    inset: (left: 10pt, top: 7pt, bottom: 7pt, right: 8pt),
    fill: rgb("#f0f4f8"),
    stroke: (left: 3pt + rgb("#475569")),
    text(size: 13pt, weight: "bold", fill: rgb("#1e293b"), it)
  )
  v(0.4em)
}

#show heading.where(level: 2): it => {
  v(0.5em)
  block(sticky: true, below: 0.3em)[
    #text(size: 11pt, weight: "bold", it)
    #v(-0.3em)
    #line(length: 100%, stroke: 0.7pt + luma(180))
  ]
}

// ─── Title page ─────────────────────────────────────────────────────
#page(header: none, footer: none)[
  #v(1em)
  #align(center)[
    #text(size: 22pt, weight: "bold", fill: rgb("#1e293b"))[Lobster — Architecture Refactoring]
    #v(0.3em)
    #text(size: 14pt, weight: "bold", fill: rgb("#475569"))[Project Roadmap]
    #v(0.3em)
    #text(size: 11pt, fill: rgb("#64748b"))[Cyril DESCHAMPS #h(1em) · #h(1em) March 2026]
  ]
  #v(0.6em)
  #line(length: 100%, stroke: 0.7pt + luma(180))
  #v(0.8em)
  #text(size: 10pt)[#outline(indent: 1.5em, depth: 2, title: none)]
  #v(1fr)
  #align(center, text(size: 9pt, fill: luma(140))[Ledger — Confidential])
]

// ═════════════════════════════════════════════════════════════════════
// DONE
// ═════════════════════════════════════════════════════════════════════

= Completed Work

#table(
  columns: (1fr, 2fr),
  align: (left, left),
  stroke: 0.5pt + luma(180),
  inset: 8pt,
  fill: (x, y) => if y == 0 { rgb("#dcfce7") } else { none },
  table.header(
    [*Task*], [*Outcome*],
  ),
  [Codebase onboarding],
  [Full understanding of the current architecture, streaming pipeline, configuration, and core types],

  [Performance analysis],
  [Identified \~2× memory overhead caused by full JSON tokenisation of response bodies],

  [Framework evaluation],
  [Compared Armeria, Finagle, Vert.x, Netty — Netty identified as best low-level option],

  [Target architecture],
  [Three-layer design documented: Frontend / Topology / Backend],

  [HTTP vs WebSocket study],
  [Analysed overhead, concurrency models, backpressure, and kernel buffer behaviour],

  [Response scanner benchmark],
  [Benchmarked 4 scanning strategies across 24 configurations. Custom scanner selected: *+103% throughput, 177× less memory* vs current],
)

// ═════════════════════════════════════════════════════════════════════
// DECISIONS
// ═════════════════════════════════════════════════════════════════════

= Open Decisions

#table(
  columns: (auto, 2fr, 2fr),
  align: (center, left, left),
  stroke: 0.5pt + luma(180),
  inset: 8pt,
  fill: (x, y) => if y == 0 { rgb("#fee2e2") } else { none },
  table.header(
    [*\#*], [*Question*], [*Impact*],
  ),
  [D1],
  [WebSocket protocol: batch over WS? One frame per object? Persistent or one-shot connections?],
  [Needed before Phase 2],

  [D2],
  [Configuration bug: incomplete encoding of request parameters in TOML],
  [May block integration tests],
)

// ═════════════════════════════════════════════════════════════════════
// PHASE 1
// ═════════════════════════════════════════════════════════════════════

= Phase 1 — Frontend / Backend / Response Scanner

#block(
  width: 100%,
  inset: 10pt,
  fill: rgb("#f8fafc"),
  stroke: (left: 3pt + rgb("#94a3b8")),
  radius: (right: 4pt),
)[
  *Goal:* establish a clean three-layer separation. Replace the current response scanner with the benchmarked custom scanner. Introduce continuation-based batch merging. No topology — single endpoint only.
]

#v(0.4em)

- *Frontend* — accept HTTP requests, split batches into individual items, create a response channel per request, drain it back to the client
- *Response scanner* — custom byte-level scanner extracting only the metadata needed (id, error) without parsing the full response body
- *Backend client* — forward requests upstream, stream responses through the scanner
- *Batch merge via continuations* — each request carries a continuation that remaps its ID and pushes the result into the originating frontend channel, enabling fan-out / fan-in
- *End-to-end integration* on a single endpoint (no routing)
- *Testing* — single request, batch, errors, large payloads

// ═════════════════════════════════════════════════════════════════════
// PHASE 2
// ═════════════════════════════════════════════════════════════════════

= Phase 2 — WebSocket + Subscriptions

#block(
  width: 100%,
  inset: 10pt,
  fill: rgb("#f8fafc"),
  stroke: (left: 3pt + rgb("#94a3b8")),
  radius: (right: 4pt),
)[
  *Goal:* extend the pipeline to WebSocket, both on the frontend and backend side. Add subscription management. Still single endpoint.
]

#v(0.4em)

- *WS frontend* — WebSocket upgrade, frame-level ingestion, response drain
- *WS backend* — WebSocket connection to upstream through the response scanner
- *Protocol matrix* — support all 4 combinations: HTTP↔HTTP, HTTP↔WS, WS↔HTTP, WS↔WS
- *Subscriptions* — detect subscribe/unsubscribe, manage lifecycle, multiplex upstream, fan-out to clients
- *Re-subscription on failover* — transparent reconnection when a backend goes unhealthy
- *Testing* — WS lifecycle, protocol combinations, shared subscriptions, failover

// ═════════════════════════════════════════════════════════════════════
// PHASE 3
// ═════════════════════════════════════════════════════════════════════

= Phase 3 — Topology with Continuations

#block(
  width: 100%,
  inset: 10pt,
  fill: rgb("#f8fafc"),
  stroke: (left: 3pt + rgb("#94a3b8")),
  radius: (right: 4pt),
)[
  *Goal:* add the routing layer. Continuations propagate through topology nodes to maintain the batch merge contract across complex routing trees.
]

#v(0.4em)

- *Request routing* — dispatch individual requests to different backends based on method
- *Continuation composition* — each topology node wraps the downstream continuation with its own logic (ID remapping, error handling, retries)
- *Failover* — re-route errored responses through a secondary backend
- *Switch* — split a batch by method, route sub-batches to different backends, merge back
- *Load balancer* — weighted round-robin over healthy backends
- *Health monitoring* — background checks feeding routing decisions
- *Topology compiler* — assemble the routing graph from configuration
- *Testing* — each node type + end-to-end across all topology shapes

// ═════════════════════════════════════════════════════════════════════
// PHASE 4
// ═════════════════════════════════════════════════════════════════════

= Phase 4 — Benchmarks + Netty Exploration

#block(
  width: 100%,
  inset: 10pt,
  fill: rgb("#f8fafc"),
  stroke: (left: 3pt + rgb("#94a3b8")),
  radius: (right: 4pt),
)[
  *Goal:* measure v2 against v1, then evaluate whether a low-level Netty migration is worth the complexity.
]

#v(0.4em)

- *End-to-end benchmark* — v2 vs v1 across all topology shapes
- *Profiling* — memory, allocation rate, GC behaviour under load
- *Comparison report* — latency percentiles, throughput, peak memory
- *Netty spike* — prototype a raw Netty passthrough, measure the overhead delta
- *Go / no-go decision* — is the Netty gain worth it? If yes, plan a migration phase; if no, proceed to cleanup

// ═════════════════════════════════════════════════════════════════════
// PHASE 5
// ═════════════════════════════════════════════════════════════════════

= Phase 5 — Cleanup

- Remove legacy code (old interpreter, old streaming pipeline, old abstractions)
- Remove unused dependencies
- Keep lightweight admin server for health probes and flowchart
- Update flowchart generation for the new architecture
- Final before/after comparison report

// ═════════════════════════════════════════════════════════════════════
// CRITICAL PATH
// ═════════════════════════════════════════════════════════════════════

= Critical Path

#block(
  width: 100%,
  inset: 12pt,
  fill: rgb("#f8fafc"),
  stroke: 0.5pt + luma(180),
  radius: 4pt,
)[
  #set text(font: "JetBrains Mono", size: 9pt)
  Done: response scanner benchmark\
  #h(1em) ↓\
  Phase 1 — Frontend / Backend / Scanner (single endpoint)\
  #h(1em) ↓\
  Phase 2 — WebSocket + Subscriptions (requires D1)\
  #h(1em) ↓\
  Phase 3 — Topology with continuations\
  #h(1em) ↓\
  Phase 4 — Benchmarks + Netty spike\
  #h(1em) ↓\
  Phase 5 — Cleanup
]

#v(0.6em)

#block(
  width: 100%,
  inset: 10pt,
  fill: rgb("#eff6ff"),
  stroke: (left: 3pt + rgb("#3b82f6")),
  radius: (right: 4pt),
)[
  *Approach:* incremental complexity — clean three-layer separation on the simplest case first, then WebSocket, then topology routing. Benchmark at the end to decide on Netty.
]
