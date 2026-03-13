// ─── Document metadata ──────────────────────────────────────────────
#set document(
  title: "Benchmark Report — JSON-RPC Response Scanner",
  author: "Cyril DESCHAMPS",
)

// ─── Page layout ─────────────────────────────────────────────────────
#set page(
  paper: "a4",
  margin: (top: 2cm, bottom: 2cm, left: 2cm, right: 2cm),
  header: [
    #set text(size: 8pt, fill: luma(120))
    #grid(columns: (1fr, 1fr),
      [Benchmark — JSON-RPC Response Scanner],
      align(right)[Pipeline v2 · Scala 3 · JMH]
    )
    #line(length: 100%, stroke: 0.5pt + luma(200))
  ],
  footer: [
    #set text(size: 8pt, fill: luma(120))
    #line(length: 100%, stroke: 0.5pt + luma(200))
    #grid(columns: (1fr, 1fr),
      [Lobster — Internal],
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

#show heading.where(level: 3): it => {
  v(0.4em)
  block(sticky: true)[
    #text(size: 10pt, weight: "bold", it)
  ]
  v(0.15em)
}

// ─── Helpers ─────────────────────────────────────────────────────────
#let code(body) = highlight(fill: luma(235), extent: 2pt, text(font: "JetBrains Mono", size: 9pt, body))

#let callout(body, color: rgb("#94a3b8")) = block(
  width: 100%,
  inset: 10pt,
  fill: color.lighten(90%),
  stroke: (left: 3pt + color),
  radius: (right: 4pt),
  body,
)

#let bar-row(label, value, max-val, color, unit: "") = {
  let pct = value / max-val * 100%
  grid(
    columns: (5.5cm, 1fr, 2.2cm),
    gutter: 6pt,
    align: (left + horizon, left + horizon, right + horizon),
    text(size: 9pt, label),
    box(
      height: 12pt,
      clip: true,
      rect(width: pct, height: 100%, fill: color, stroke: none, radius: 2pt),
    ),
    text(size: 8.5pt, weight: "bold", str(value) + unit),
  )
  v(2pt)
}

// ─── Title page ─────────────────────────────────────────────────────
#page(header: none, footer: none)[
  #v(1em)
  #align(center)[
    #text(size: 22pt, weight: "bold", fill: rgb("#1e293b"))[Lobster — Pipeline v2]
    #v(0.3em)
    #text(size: 14pt, weight: "bold", fill: rgb("#475569"))[Performance Benchmark: JSON-RPC Response Scanner]
    #v(0.3em)
    #text(size: 11pt, fill: rgb("#64748b"))[Cyril DESCHAMPS #h(1em) · #h(1em) March 2026]
  ]
  #v(0.6em)
  #line(length: 100%, stroke: 0.7pt + luma(180))
  #v(0.8em)
  #text(size: 10pt)[#outline(indent: 1.5em, depth: 2, title: none)]
  #v(1fr)
  #align(center, text(size: 9pt, fill: luma(140))[Lobster — Internal])
]

// ═════════════════════════════════════════════════════════════════════
// EXECUTIVE SUMMARY & METHODOLOGY
// ═════════════════════════════════════════════════════════════════════

= Executive Summary & Methodology

== TL;DR

#callout()[
  The current production scanner (fs2-data-json) fully tokenises every JSON response, including
  the large #code[result] body we never read. We benchmarked a byte-level two-pass replacement that
  splits objects by depth with brackets, then extracts only #code[id] and #code[error] via
  jsoniter-scala. It is dramatically faster and lighter.

  *New solution vs current production:*
  - *Throughput:* 41 ops/s vs 20 ops/s *(+103%)*
  - *Heap alloc/op:* 532 KB vs 94,136 KB *(177× less)*
  - *GC cycles:* ≈ 0 vs 312 cycles
]

== Problem Context

The pipeline backend receives *batched JSON-RPC responses* from upstream services as a raw byte
stream. Each batch contains up to 1,000 individual JSON objects (~10 MB). Two operations must
be performed on each object without full deserialization:

- *Splitting* — identify `{`/`}` boundaries in the byte stream, correctly handling strings,
  escapes, and nesting depth.
- *Metadata extraction* — read #code[id] and #code[errored] from top-level fields, skipping
  the potentially large #code[result] body.

We benchmarked four different approaches to solve this, from a full token-level FS2 pipeline
to hand-optimised byte-level scanners. A second benchmark then selected the optimal accumulation
data structure for the chosen approach.

== Test Environment

#table(
  columns: (1fr, 2fr),
  align: (left, left),
  stroke: 0.5pt + luma(180),
  inset: 8pt,
  fill: (x, y) => if y == 0 { rgb("#f0f4f8") } else { none },
  table.header([*Parameter*], [*Value*]),
  [Language / Effect system],  [Scala 3, Cats Effect 3, FS2],
  [Benchmark harness],         [JMH (Java Microbenchmark Harness)],
  [JSON codec],                [jsoniter-scala (metadata extraction + skip)],
  [Baseline tokenizer],        [fs2-data-json (Phase 1 only)],
  [Responses per batch],        [100 and 1,000 JSON-RPC objects in the `[...]` array],
  [Response sizes],            [256 B (production-typical) · 10 KB (stress)],
  [TCP chunk sizes],           [4,096 B and 8,192 B],
  [Payload types],             [flat · nested · escaped],
)

#v(0.6em)

#grid(
  columns: (1fr, 1fr),
  gutter: 10pt,
  callout(color: rgb("#94a3b8"))[
    *Phase 1 — Architecture*\
    Compare 4 scanning strategies end-to-end on 1,000 × 10 KB responses.
  ],
  callout(color: rgb("#94a3b8"))[
    *Phase 2 — Data Structures*\
    With two-pass selected, compare 5 accumulation structures across all configurations
    (2 batch sizes × 2 chunk sizes × 3 payload types × 2 response sizes = 24 combos).
  ],
)

== Phase 1 Approaches

#table(
  columns: (auto, auto, 2fr),
  align: (left, left, left),
  stroke: 0.5pt + luma(180),
  inset: 8pt,
  fill: (x, y) => if y == 0 { rgb("#f0f4f8") } else { none },
  table.header([*Name*], [*Architecture*], [*Key characteristic*]),
  [fs2data],        [Two-pass (tokenize + extract)], [Full fs2-data-json token pipeline; parses entire body including #code[result]],
  [split+jsoniter], [Two-pass (split + jsoniter)],   [Byte-level #code[\{]/#code[\}] splitter, then jsoniter #code[skip()] for metadata],
  [enum-scanner],   [Single-pass (Scala 3 enums)],   [Fused split+extract; enum states, tuple pattern match in hot loop],
  [trie-scanner],   [Single-pass (Int state + trie)],[Fused split+extract; #code[inline val Int] states, custom trie automaton; ~400 lines],
)

#v(0.4em)

== Phase 2 Data Structures

With the two-pass architecture selected, the splitter's internal #code[pending] accumulator
(chunks collected between `{` and `}`) was benchmarked with five collection types:

#table(
  columns: (auto, 2fr, 2fr),
  align: (left, left, left),
  stroke: 0.5pt + luma(180),
  inset: 8pt,
  fill: (x, y) => if y == 0 { rgb("#f0f4f8") } else { none },
  table.header([*Name*], [*Type*], [*Strategy*]),
  [chain],      [#code[Chain[Chunk[Byte]]]],      [Functional append O(1), lightweight #code[Append] wrappers],
  [vector],     [#code[Vector[Chunk[Byte]]]],     [Persistent append O(~1), trie-based indexed access],
  [list],       [#code[List[Chunk[Byte]]]],       [Prepend O(1), #code[reverse] on emit],
  [listbuffer], [#code[ListBuffer[Chunk[Byte]]]], [Mutable append O(1), #code[toList] on emit],
  [arrayraw],   [#code[Array[AnyRef]] (GrowBuf)], [Mutable capacity-doubling array, #code[Arrays.copyOf] on emit],
)

// ═════════════════════════════════════════════════════════════════════
// RESULTS & VISUALS
// ═════════════════════════════════════════════════════════════════════

= Results

== Phase 1 — Architecture Comparison

#table(
  columns: (auto, auto, auto, auto, auto),
  align: (left, center, center, center, center),
  stroke: 0.5pt + luma(180),
  inset: 8pt,
  fill: (x, y) => if y == 0 { rgb("#f0f4f8") } else { none },
  table.header(
    [*Solution*], [*chunk\=4096 (ops/s)*], [*chunk\=8192 (ops/s)*], [*Alloc/op (4096)*], [*GC cycles*],
  ),
  [trie-scanner],   [70.8 ± 1.4],  [32.8 ± 0.04], [238 KB],      [≈ 0],
  [split+jsoniter], [40.5 ± 0.6],  [41.8 ± 1.0],  [597 KB],      [≈ 0],
  [enum-scanner],   [33.8 ± 0.05], [33.4 ± 0.6],  [255 KB],      [≈ 0],
  [fs2data],        [19.0 ± 0.2],  [21.5 ± 0.2],  [97,352 KB],   [305],
)

#v(0.3em)

#callout(color: rgb("#d97706"))[
  The single-pass scanners (trie-scanner, enum-scanner) showed *unstable results* — trie-scanner
  in particular dropped −54% between chunk sizes and exhibited high run-to-run JMH variance, likely
  due to JIT non-determinism. Only split+jsoniter remained consistent. This ruled out single-pass
  approaches regardless of their peak throughput.
]

== Phase 2 — Data Structure Comparison

Results aggregated across all 24 configurations (2 batch sizes × 2 chunk sizes × 3 payload
types × 2 response sizes). For each configuration, the structure with the best throughput or
lowest allocation "wins" that config.

#table(
  columns: (auto, auto, auto, auto),
  align: (left, center, center, center),
  stroke: 0.5pt + luma(180),
  inset: 8pt,
  fill: (x, y) => if y == 0 { rgb("#f0f4f8") } else { none },
  table.header(
    [*Structure*], [*Throughput wins*], [*Alloc wins*], [*Avg alloc vs chain*],
  ),
  [*chain*],    [*8 / 24*],  [*12 / 24*], [baseline],
  [vector],     [5 / 24],    [3 / 24],    [−1%],
  [arrayraw],   [6 / 24],    [3 / 24],    [+12%],
  [list],       [5 / 24],    [0 / 24],    [+2%],
  [listbuffer], [0 / 24],    [6 / 24],    [+1%],
)

#v(0.4em)

=== Throughput wins by configuration

#bar-row("chain",       8,  24, rgb("#3b82f6"), unit: " / 24")
#bar-row("arrayraw",    6,  24, rgb("#0d9488"), unit: " / 24")
#bar-row("vector",      5,  24, rgb("#7c3aed"), unit: " / 24")
#bar-row("list",        5,  24, rgb("#94a3b8"), unit: " / 24")
#bar-row("listbuffer",  0,  24, rgb("#f97316"), unit: " / 24")

#v(0.3em)

=== Allocation wins by configuration

#bar-row("chain",       12, 24, rgb("#3b82f6"), unit: " / 24")
#bar-row("listbuffer",  6,  24, rgb("#7c3aed"), unit: " / 24")
#bar-row("vector",      3,  24, rgb("#0d9488"), unit: " / 24")
#bar-row("arrayraw",    3,  24, rgb("#f97316"), unit: " / 24")
#bar-row("list",        0,  24, rgb("#94a3b8"), unit: " / 24")

#v(0.3em)

#callout(color: rgb("#16a34a"))[
  No structure dominates all configurations. *Chain* has the best overall balance: most
  throughput wins (8/24) and most allocation wins (12/24). Vector is a close second but wins
  less often. #code[arrayraw] is competitive on throughput (6/24) but consistently the worst
  allocator (+12% on average) due to #code[Arrays.copyOf] on every emit.
]

// ═════════════════════════════════════════════════════════════════════
// ANALYSIS & FINAL RECOMMENDATION
// ═════════════════════════════════════════════════════════════════════

= Analysis & Final Recommendation

== Phase 1 Takeaway

The single-pass approaches were discarded due to *empirically unstable* JMH results — high
run-to-run variance and chunk-size sensitivity, likely caused by JIT non-determinism on complex
branching methods. The two-pass split+jsoniter architecture was the only one to produce
*consistent, reproducible* numbers across all configurations.

Beyond stability, the two-pass approach also offers better maintainability (no manual state
machines) and separation of concerns (splitter and codec evolve independently).


== Final Recommendation

#callout(color: rgb("#3b82f6"))[
  *Deploy: Two-Pass Pipeline with Chain Accumulation*
  #v(6pt)
  #text(font: "JetBrains Mono", size: 9pt)[
    bytes → JsonObjectSplitter (Chain\[Chunk\[Byte\]\]) → ResponseMetaCodec (jsoniter) → LazyResponse
  ]
]

#v(0.5em)

#grid(
  columns: (1fr, 1fr),
  gutter: 10pt,
  block(inset: 10pt, fill: rgb("#f8fafc"), stroke: 0.5pt + luma(180), radius: 4pt)[
    *Use #code[Chain] for accumulation*
    #v(3pt)
    #text(size: 9pt)[
      Best overall balance across 24 configurations: most throughput wins (8/24)
      and most allocation wins (12/24). Append is O(1); mono-chunk fast-path avoids copies.
    ]
  ],
  block(inset: 10pt, fill: rgb("#f8fafc"), stroke: 0.5pt + luma(180), radius: 4pt)[
    *Avoid fs2data for this path*
    #v(3pt)
    #text(size: 9pt)[
      418× more allocations, 305 GC cycles/op, full tokenisation of large
      #code[result] bodies. Reserve for paths needing streaming token-level access.
    ]
  ],
)
