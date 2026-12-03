// ─── Helpers (shared via lib.typ) ────────────────────────────────────
#import "lib.typ": *

// ─── Document metadata ──────────────────────────────────────────────
#set document(
  title: "Lobster Onboarding — Cyril DESCHAMPS",
  author: "Jonathan WINANDY",
)

// ─── Page layout ─────────────────────────────────────────────────────
#set page(
  paper: "a4",
  margin: (top: 2cm, bottom: 2cm, left: 2cm, right: 2cm),
  header: [
    #set text(size: 8pt, fill: luma(120))
    #grid(columns: (1fr, 1fr),
      [Lobster Onboarding — Cyril DESCHAMPS],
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
#set heading(numbering: "1.")
#set table(inset: 7pt)
#set list(spacing: 0.8em)
#set enum(spacing: 0.8em)
#set figure(gap: 0.6em)
#show figure: set block(above: 0.8em, below: 0.8em)

// ─── Heading styles (sticky: true prevents orphaned headings) ───────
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

// ─── Title + Table of contents (single page) ────────────────────────
#page(header: none, footer: none)[
  #v(1em)
  #align(center)[
    #text(size: 22pt, weight: "bold", fill: rgb("#1e293b"))[Lobster — Internship Onboarding]
    #v(0.3em)
    #text(size: 11pt, fill: rgb("#64748b"))[Refonte de l'architecture software #h(1em) · #h(1em) Cyril DESCHAMPS #h(1em) · #h(1em) March 2026]
  ]
  #v(0.6em)
  #line(length: 100%, stroke: 0.7pt + luma(180))
  #v(0.8em)
  #text(size: 10pt)[#outline(indent: 1.5em, depth: 2, title: none)]
  #v(1fr)
  #align(center, text(size: 9pt, fill: luma(140))[Ledger — Confidential])
]

// ─── Content ─────────────────────────────────────────────────────────
#include "01-context.typ"
#include "02-architecture.typ"
#include "03-codebase.typ"
#include "04-ecosystem.typ"
#include "05-mission.typ"
#include "06-research-tracks.typ"
#include "07-references.typ"
